//! A voter and the two ways work reaches it (design Sections 3.2, 3.3,
//! 22.1).
//!
//! [`Node`] drives the protocol machine and its store. This is the layer
//! above: what turns an arriving frame into an event that machine may
//! consume, and what a voter's own evidence looks like to the collector
//! that counts it.
//!
//! # Two routes, one door
//!
//! A submission arrives either on the peer plane from a collector in
//! another process, or -- when the collector is in *this* process -- out
//! of the voter's own [`Ingress`]. The two differ in how the bytes got
//! here and in nothing else. Both are parsed by the same bounded frame
//! reader, with the same class limits; both are admitted by
//! [`coord_collector::admitted_from_submit`], which mints the receipt
//! only after checking that the submitting role is one that may act on a
//! client's behalf; both then step the same machine, against the same
//! ballot, through the same store.
//!
//! The local route is not permitted to be shorter than that. Skipping
//! the network is a transport optimization; skipping the admission
//! boundary would be a second, weaker way into the protocol, and a
//! cluster with two ways in has the properties of the weaker one.
//!
//! # A local vote is still one vote
//!
//! A voter running beside the collector does not get to acknowledge its
//! own submission. Its evidence is produced by the machine, held by the
//! outbox until the record behind it is durable, and handed to the
//! collector as a frame with this replica's committed identity on it --
//! whereupon it is validated and deduplicated by voter identity exactly
//! as a frame off the wire is. There is no local-success flag and no
//! pre-counted acknowledgement, which is what keeps one co-located voter
//! from looking like a quorum.

use coord_collector::{
    FreshnessAnswerV1, IngressError, MonotonicMillis, ReadAnswerV1, ReadOutcomeV1, ReadRefusal,
    admitted_from_submit, decode_freshness, decode_read, freshness_answer_frame, read_answer_frame,
};
use coord_consensus::frames::wire::FrameMessage;
use coord_core::effect::{BootId, PeerId};
use coord_core::event::{AuthenticatedPeerMessage, Event, PeerProvenance};
use coord_membership::membership::Membership;
use coord_storage::Persistence;
use coord_types::CommandId;
use coord_types::ids::{Ballot, ClusterId, DomainId, ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::{FrameReader, WireError};

use crate::mailbox::Ingress;
use crate::node::{DriveError, Machine, Node, Outbound};
use crate::reads::{Evaluated, Leading, ReadBarrier, evaluate};

/// The longest frame of a log fits the window of a stream between voters, so it
/// crosses in one go: it holds commands of [`MAX_FRAME_BYTES`], or one of the largest
/// request with up to 128 KiB beside it.
///
/// [`MAX_FRAME_BYTES`]: coord_consensus::frames::wire::MAX_FRAME_BYTES
const _: () = {
    let window = coord_transport::LaneLimits::CONTROL.stream_receive_window;
    let request = coord_types::logical_v1::limits::MAX_REQUEST_BYTES + 128 * 1024;
    assert!(request as u64 <= window);
    assert!(coord_consensus::frames::wire::MAX_FRAME_BYTES as u64 <= window);
};

/// The replica identity reserved for a domain's trusted collector.
///
/// A collector is not a node. It holds no replica identity, votes on
/// nothing and appears in no configuration; the protocol machines need
/// a [`PeerId`] only to say "this send is the collector's" rather than
/// a peer's. This is that label.
///
/// It is reserved rather than derived because the property that matters
/// is simply that no voter has it, and [`collector_peer`] checks
/// exactly that against the committed configuration rather than
/// trusting an identity space to stay disjoint.
pub const COLLECTOR_LABEL: ReplicaId = ReplicaId([0xff; 16]);

/// The peer identity this domain's voters address their collector as.
///
/// `None` when the committed configuration names a voter holding the
/// reserved label, which would make a voter's evidence and a peer's
/// send indistinguishable to the driver.
pub fn collector_peer(membership: &Membership) -> Option<PeerId> {
    if membership.voters().any(|v| v.node == COLLECTOR_LABEL) {
        return None;
    }
    Some(PeerId {
        replica: COLLECTOR_LABEL,
        incarnation: ReplicaIncarnation::ZERO,
    })
}

/// Where a submission came from, and therefore where its evidence goes.
///
/// A voter's evidence belongs to the collector that submitted the
/// command, not to whichever collector happens to share its process. In
/// a deployment where every node runs a frontend, sending it to the
/// local one would give the caller's collector nothing to count and
/// would hand a second collector evidence for a request it never made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    /// A collector in this process, through the voter's own ingress.
    Local,
    /// A collector on the other end of an API-class connection.
    Connection(u64),
}

/// How many commands a voter remembers a collector for.
///
/// Bounded, because a collector that submitted and vanished must not
/// cost this replica memory for ever. Falling out of the bound costs a
/// caller its evidence and nothing else: the command is committed and
/// durable either way, and the caller resolves it by identity.
const ORIGINS: usize = 4096;

/// Why a frame offered to a voter was not admitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The bytes are not one well-formed frame of a permitted class.
    Malformed(WireError),
    /// The frame is not a submission this submitter may make.
    NotAdmissible(IngressError),
}

/// One voter of one domain, with the ingress a collector in this process
/// delivers through.
pub struct Voter<P: Persistence> {
    node: Node<P>,
    ingress: Ingress,
    /// This domain's committed origin, which a submission's claims must
    /// have been attested for.
    origin: (ClusterId, DomainId),
    ballot: Ballot,
    provenance: PeerProvenance,
    origins: alloc_map::Origins,
    /// Local submissions admitted since boot (diagnostic).
    pub admitted: u64,
    /// Local submissions refused at the door since boot (diagnostic).
    pub refused: u64,
    /// Queued transitions refused because a higher ballot was promised
    /// (diagnostic, task-d01).
    pub fenced: u64,
    /// The highest ballot the store was fenced at. A fence never moves
    /// back, so a voter whose promise did not become durable is below it,
    /// and a campaign for anything at or under it would be refused by its
    /// own store. Compared within an epoch only (`highest`): a fence
    /// from another epoch is not a bound on this one's ballots.
    fenced_at: Option<Ballot>,
    /// The reads this voter holds as a leader (task-d50).
    reads: ReadBarrier,
    /// The projection's completed frontier and the journaled position
    /// read just before the last view taken for due reads, when that view
    /// was behind one of them (task-d58; #185, lead 17:43). While both
    /// still read exactly this, a new view would show what that one did.
    reads_behind_at: Option<(u64, Option<coord_types::ids::ExecutionPosition>)>,
    /// Marked commands whose release this voter, as their leader,
    /// publishes again once its projection holds their retry record
    /// (task-d100, step A). Bounded by [`ORIGINS`], oldest first: a
    /// collector that is still waiting asks again.
    release_again: std::collections::BTreeMap<CommandId, ReleaseAgain>,
    /// The projection's completed frontier when the waiting releases
    /// were last looked up and some still waited: until a commit moves
    /// it, a new snapshot would show the same (#204 review).
    release_again_seen_at: Option<u64>,
    /// How many snapshots the waiting releases were looked up in
    /// (diagnostic).
    release_again_lookups: u64,
    /// Promises and reports waiting for their peer's store row to be
    /// durable (task-d121, C1), under its batch, in the order they came.
    held_peers: crate::peer_store::HeldFrames,
    /// The ballot whose installed Sync's counted stores this voter has
    /// learned (task-d121, C1). They are read from the Sync's durable row
    /// once the machine is synchronized at its ballot, not taken from a
    /// received frame: a voter lowering in groups installs a Sync only
    /// after a later flush, and Syncs it caches or refuses meanwhile are
    /// none of its business (Codex on #326). At boot this is `None`, so
    /// the Sync it synchronized to is learned again.
    learned_sync: Option<Ballot>,
    /// The domain's admission rate, kept while this voter leads
    /// (task-d170).
    domain_rate: Option<crate::domain_rate::DomainRate>,
    /// The catch-up reserve this voter keeps while it leads (task-d172),
    /// the ballot it was kept under, and the rate it holds the domain
    /// to while one runs.
    reserve: Option<crate::reserve::CatchUpReserve>,
    reserve_ballot: Option<Ballot>,
    reserve_rate: Option<crate::domain_rate::DomainRate>,
    /// Submissions dropped at the reserve's rate since this voter started.
    reserve_limited: u64,
    /// What the reserve changed, kept for the log.
    reserve_changes: Vec<crate::reserve::ReserveChange>,
    /// Progress reports read while leading, and refused (task-d172).
    progress_read: u64,
    progress_refused: u64,
    /// The stores of Syncs this voter learned from their durable rows
    /// rather than from its synchronized selection, a superseded Sync's
    /// (Astra on #326's five-voter case, again on #327), kept until the
    /// peer-store batches settle: a failed one is learned again.
    counted_unsettled: Vec<(
        Ballot,
        std::collections::BTreeMap<
            coord_types::ids::ReplicaId,
            coord_consensus::recovery::CountedStore,
        >,
    )>,
}

/// A marked command's release waiting to be published again (task-d100,
/// step A).
#[derive(Clone, Copy, Debug)]
struct ReleaseAgain {
    /// The command's retry key, where its record is.
    key: coord_types::RetryKey,
    /// The decided payload's admission digest.
    admission: coord_types::identity::Digest32,
    /// What this leader had executed through when it was asked: the
    /// command executed at or below it. A projection applied that far
    /// with no record for the key never will hold one: the command was
    /// refused at admission, which records nothing under the key
    /// (#204 review).
    executed_by: coord_types::ids::ExecutionPosition,
}

/// What a leader's catch-up reserve holds now (task-d172, task-d173).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatchUpReading {
    /// The rate the reserve holds the domain to, if one runs.
    pub rate: Option<u32>,
    /// The voters a reserve runs for, each with its lag.
    pub lagging: Vec<(ReplicaId, u64)>,
    /// The voters marked for replacement.
    pub replace: Vec<(ReplicaId, crate::reserve::Replace)>,
}

impl<P: Persistence> Voter<P> {
    /// A voter over `node`, taking local submissions from `ingress` and
    /// voting at `ballot`.
    ///
    /// The provenance this voter's evidence carries is built here, once,
    /// from the ingress's committed identity. It is not derived from
    /// anything a frame says, which is why the collector can count it
    /// the same way it counts a peer's.
    ///
    /// The store is told the same ballot here, whatever it was opened
    /// with: it stamps every transition it records, and the ballot the
    /// machine steps at is this one ([`Persistence::follow_ballot`]).
    pub fn new(
        mut node: Node<P>,
        ingress: Ingress,
        origin: (ClusterId, DomainId),
        ballot: Ballot,
    ) -> Self {
        let provenance = PeerProvenance::from_local_voter(ingress.replica(), ingress.incarnation());
        node.applier_mut().store_mut().follow_ballot(ballot);
        Voter {
            node,
            ingress,
            origin,
            ballot,
            provenance,
            origins: alloc_map::Origins::new(ORIGINS),
            admitted: 0,
            refused: 0,
            fenced: 0,
            fenced_at: None,
            reads: ReadBarrier::new(),
            reads_behind_at: None,
            release_again: std::collections::BTreeMap::new(),
            release_again_seen_at: None,
            release_again_lookups: 0,
            held_peers: crate::peer_store::HeldFrames::default(),
            learned_sync: None,
            counted_unsettled: Vec::new(),
            domain_rate: None,
            reserve: None,
            reserve_ballot: None,
            reserve_rate: None,
            reserve_limited: 0,
            reserve_changes: Vec::new(),
            progress_read: 0,
            progress_refused: 0,
        }
    }

    /// Keep a catch-up reserve with `limits` while this voter leads
    /// (task-d172), or none.
    pub fn set_reserve(&mut self, limits: Option<crate::reserve::ReserveLimits>) {
        self.reserve = limits.map(crate::reserve::CatchUpReserve::new);
        self.reserve_rate = None;
    }

    /// The catch-up reserve this voter keeps when it leads, if any.
    pub const fn reserve(&self) -> Option<&crate::reserve::CatchUpReserve> {
        self.reserve.as_ref()
    }

    /// The rate the reserve holds the domain to at `now`, if this voter
    /// leads and one runs, and the submissions dropped at it since this
    /// voter started. Read afresh from the reserve, by the leader's
    /// clock, never from the bucket the last submission left (#476
    /// review).
    pub fn reserve_reading(&self, now: std::time::Instant) -> (Option<u32>, u64) {
        let ballot = self.leading().map(|l| l.ballot);
        let rate = self
            .reserve
            .as_ref()
            .filter(|_| ballot.is_some() && self.reserve_ballot == ballot)
            .and_then(|r| r.rate(self.domain_per_second(), now));
        (rate, self.reserve_limited)
    }

    /// The reserve as this voter keeps it now, if it leads the ballot it
    /// was kept under: the voters a reserve runs for, each with its lag,
    /// and the voters marked for replacement (task-d173).
    pub fn catch_up_reading(&self, now: std::time::Instant) -> Option<CatchUpReading> {
        let ballot = self.leading().map(|l| l.ballot);
        let reserve = self
            .reserve
            .as_ref()
            .filter(|_| ballot.is_some() && self.reserve_ballot == ballot)?;
        Some(CatchUpReading {
            rate: reserve.rate(self.domain_per_second(), now),
            lagging: reserve.lagging(now),
            replace: reserve
                .replace()
                .iter()
                .map(|(voter, mark)| (*voter, *mark))
                .collect(),
        })
    }

    fn domain_per_second(&self) -> Option<u32> {
        self.domain_rate
            .as_ref()
            .map(crate::domain_rate::DomainRate::per_second)
    }

    /// A voter's progress report (task-d172), from its collector: how far
    /// it has executed. Read only while this voter leads the ballot the
    /// report names. What it changes in the reserve is kept for
    /// [`Self::take_reserve_changes`].
    pub fn on_progress(&mut self, progress: &coord_collector::ProgressV1, now: std::time::Instant) {
        let Some(leading) = self.leading() else {
            return;
        };
        if progress.ballot != leading.ballot
            || progress.replica == self.provenance.from()
            || self.reserve.is_none()
        {
            return;
        }
        self.progress_read += 1;
        let entered = self.node.machine().entered();
        let executed = self.node.machine().executed_through().get();
        self.follow_reserve(now);
        let change = self.reserve.as_mut().and_then(|reserve| {
            reserve.report(
                progress.replica,
                progress.executed.get(),
                executed,
                entered,
                now,
            )
        });
        self.reserve_changes.extend(change);
        self.follow_reserve(now);
    }

    /// Move the reserve on to `now` by this voter's clock (task-d172): end
    /// a reserve past its bound and forget a voter that stopped
    /// reporting, though no report or submission arrives, and drop it
    /// all once this voter no longer leads. Called on each turn.
    pub fn tick_reserve(&mut self, now: std::time::Instant) {
        if self.reserve.is_some() {
            self.follow_reserve(now);
        }
    }

    /// Count a progress report refused before it was read: not from the
    /// collector beside the voter it names, or undecodable.
    pub const fn refuse_progress(&mut self) {
        self.progress_refused += 1;
    }

    /// Progress reports read while this voter led a ballot they named,
    /// and refused, since it started (task-d172).
    pub const fn progress_counts(&self) -> (u64, u64) {
        (self.progress_read, self.progress_refused)
    }

    /// What the reserve changed since the last call, for the log: a
    /// reserve's start, its close and its end at the bound.
    pub fn take_reserve_changes(&mut self) -> Vec<crate::reserve::ReserveChange> {
        std::mem::take(&mut self.reserve_changes)
    }

    /// Bring the reserve to `now`: cleared under a new ballot or once
    /// this voter no longer leads, past-bound reserves ended, and the
    /// bucket set to the rate it holds the domain to, or taken away
    /// where none runs.
    fn follow_reserve(&mut self, now: std::time::Instant) {
        let ballot = self.leading().map(|l| l.ballot);
        // What was kept under another ballot, or before this voter
        // stepped down, says nothing of this one.
        if self.reserve_ballot != ballot {
            if let Some(reserve) = self.reserve.as_mut() {
                reserve.clear();
            }
            self.reserve_ballot = ballot;
        }
        if ballot.is_some()
            && let Some(reserve) = self.reserve.as_mut()
        {
            let ended = reserve.tick(now);
            self.reserve_changes.extend(ended);
        }
        let (rate, _) = self.reserve_reading(now);
        match (rate, self.reserve_rate.as_mut()) {
            (None, _) => self.reserve_rate = None,
            (Some(r), Some(bucket)) => bucket.set_per_second(r),
            (Some(r), None) => self.reserve_rate = Some(crate::domain_rate::DomainRate::new(r)),
        }
    }

    /// Bound the new commands this voter proposes while it leads to
    /// `per_second` (task-d170): the domain's admission rate, which no
    /// frontend's own bound sets for the domain as a whole. `None` is no
    /// bound.
    pub fn set_domain_rate(&mut self, per_second: Option<u32>) {
        self.domain_rate = per_second.map(crate::domain_rate::DomainRate::new);
    }

    /// The domain's admission rate this voter keeps when it leads, if one
    /// is set (task-d170).
    pub const fn domain_rate(&self) -> Option<&crate::domain_rate::DomainRate> {
        self.domain_rate.as_ref()
    }

    /// The identity this voter's evidence reaches a collector under.
    pub const fn provenance(&self) -> PeerProvenance {
        self.provenance
    }

    /// A handle for a collector in this process to deliver through.
    pub fn route(&self) -> crate::mailbox::LocalRoute {
        self.ingress.route()
    }

    /// The node.
    pub const fn node(&self) -> &Node<P> {
        &self.node
    }

    /// The node, once this voter is done.
    pub fn into_node(self) -> Node<P> {
        self.node
    }

    /// The node, mutably.
    pub const fn node_mut(&mut self) -> &mut Node<P> {
        &mut self.node
    }

    /// The ballot this voter is at.
    pub const fn ballot(&self) -> Ballot {
        self.ballot
    }

    /// Move to `ballot` (a campaign, or an adopted higher one).
    ///
    /// The store moves with it. The machine is stepped at this voter's
    /// ballot, and the store stamps what it records with its own, so the
    /// two are one value kept in two places: moving only this one would
    /// record every later promise and vote under the ballot before.
    ///
    /// Nothing in production calls this yet. The points where a voter
    /// adopts a higher ballot are inside `coord-consensus` -- a
    /// follower's `NewLeader`, and a promise row turning durable
    /// (`PromiseOutcome::Promised`) -- and neither is surfaced to the
    /// voter, so a promise for a higher ballot would still be stamped
    /// with the one this voter was built at. Since task-d01 every ballot
    /// the voter adopts comes through here: its own campaign
    /// ([`Voter::campaign`]), a candidate's `NewLeader` (before the promise
    /// row is written, see [`Voter::on_peer`]), and any promise the
    /// machine made by another path ([`Voter::follow_machine`]).
    pub fn set_ballot(&mut self, ballot: Ballot) {
        self.ballot = ballot;
        self.node.applier_mut().store_mut().follow_ballot(ballot);
    }

    /// Campaign for the next ballot, led by this voter (task-d01).
    ///
    /// The order is the whole of the wiring. The ballot moves first, so
    /// the promise this voter makes itself is stamped with the ballot it
    /// promises; the campaign then queues that promise and asks the other
    /// voters for theirs; and the store is fenced at the new ballot last,
    /// which refuses what was still queued under the old one -- work the
    /// old leader's ballot can no longer make durable -- and keeps the
    /// promise row. A leader does not campaign, and nor does a voter whose
    /// ballot number cannot be advanced.
    ///
    /// Returns the ballot campaigned for, or `None` when there was nothing
    /// to do.
    pub fn campaign(&mut self) -> Result<Option<(Ballot, Outbound)>, DriveError> {
        if self.leads() {
            return Ok(None);
        }
        if self.node.is_parked() {
            // It has a log that it can't campaign with as it is. Started again, it is
            // the voter of that log, which can.
            return Err(DriveError::Engine(
                "a voter that left a frame ballot has no leader to follow: it has to \
                 start again in that ballot to campaign"
                    .into(),
            ));
        }
        // Above the fence as well: after a promise that did not become
        // durable the voter is back below the ballot its store is fenced
        // at, and the successor of what it holds and has promised can be
        // under that fence (a candidate with a higher replica id at the
        // same number), which its own store refuses every time.
        let held = highest(self.ballot, self.node.machine().promised());
        // Above any ballot this voter refused as behind (task-d10): that
        // candidate promised itself the ballot and hears nothing below
        // it, and it has to follow this campaign's leader to catch up.
        let held = self
            .node
            .machine()
            .outranked()
            .map_or(held, |refused| highest(held, refused));
        let highest = self.fenced_at.map_or(held, |fence| highest(held, fence));
        let Ok(ballot) = highest.successor(self.ingress.replica()) else {
            return Ok(None);
        };
        let before = self.ballot;
        self.set_ballot(ballot);
        let mut out = self.node.campaign(ballot, &self.ballot)?;
        if self.node.machine().promised() != ballot {
            // The machine refused to campaign (it has not booted, or the
            // ballot is not one it can lead): nothing was promised, so
            // nothing moves. One in frame ballots may promise it later, once
            // its log is durable, and `follow_frames` follows it then.
            self.set_ballot(before);
            return Ok(None);
        }
        out.absorb(self.fence()?);
        Ok(Some((ballot, out)))
    }

    /// Publish a selection this voter bound durably before it last
    /// stopped (see [`Node::resume_campaign`]); the voter is already at
    /// the decision's ballot.
    pub fn resume_campaign(
        &mut self,
        decision: coord_consensus::SyncDecision,
    ) -> Result<Outbound, DriveError> {
        self.node.resume_campaign(decision, &self.ballot)
    }

    /// Bring a voter whose link has come back onto the ballot this voter
    /// leads (task-d01): a `NewLeader` for it, which the voter promises if
    /// it has not already, and the Sync follows when its promise arrives
    /// (see [`Voter::on_peer`]).
    ///
    /// A campaign asks every voter once, and a voter that was away then
    /// -- down, or cut off -- never heard it: it comes back still leading,
    /// or still following, a ballot the domain has left, and nothing
    /// else would tell it. Nothing to say for the genesis ballot, which
    /// every voter starts at.
    ///
    /// The Sync goes with it. A voter that had promised this ballot and
    /// not received its Sync before it stopped refuses a `NewLeader` for
    /// the ballot it has already promised, so it sends no promise and
    /// would never be sent the Sync on one. It takes the Sync directly. A
    /// voter that has not promised the ballot refuses the Sync, harmlessly,
    /// and promises on the `NewLeader`. One that already has it ignores
    /// the copy.
    pub fn welcome(&self, replica: ReplicaId) -> Outbound {
        let mut out = Outbound::default();
        if self.leads()
            && replica != self.ingress.replica()
            && let Some(decision) = self.node.won()
        {
            let to = PeerId {
                replica,
                incarnation: ReplicaIncarnation::ZERO,
            };
            out.peer.push((
                to,
                coord_consensus::ProtocolMessage::NewLeader {
                    ballot: self.ballot,
                    executed: self.node.machine().executed_through(),
                    store: self.node.machine().identity().store,
                }
                .encode(),
            ));
            out.peer.push((
                to,
                coord_consensus::ProtocolMessage::Sync(decision.clone()).encode(),
            ));
        }
        out
    }

    /// Follow the machine after a step: adopt any higher ballot it has
    /// promised, and change role when it has won a campaign or been
    /// deposed (task-d01).
    ///
    /// Every entry point that steps the machine ends here, so a ballot
    /// the machine moved to by any path reaches the store, and the store
    /// is fenced at it.
    pub fn follow_machine(&mut self) -> Result<Outbound, DriveError> {
        let mut out = Outbound::default();
        let promised = self.node.machine().promised();
        if higher(&promised, &self.ballot) {
            self.set_ballot(promised);
            out.absorb(self.fence()?);
        } else if higher(&self.ballot, &promised) {
            // The promise this voter fenced for did not become durable, and
            // the machine is back at the ballot it had. The voter follows
            // it, so what the machine does is stamped with the ballot it
            // does it under. The store's fence does not move back. Work
            // stamped below it is refused at submit, and counted, until
            // the voter promises that ballot or a higher one again. For a
            // follower the refusal reaches the machine as a failed barrier
            // (`Node::one_round`): the transition is definitely not
            // committed, and the voter serves on. A leader stops instead,
            // and so does a refused apply (`DriveError::Fenced`); the fence
            // is in memory only, so a restart resumes at the promised
            // ballot. A voter that does not vote is always safe, and its
            // own next campaign goes above the fence (`Voter::campaign`).
            self.set_ballot(promised);
        }
        if let Some(changed) = self.node.change_role(&self.ballot)? {
            out.absorb(changed);
        }
        // A leader that refused a higher ballot as behind leads again above
        // it, at once (task-d10). The refused voter promised itself that
        // ballot and hears nothing below it, so under this leader's ballot
        // it would sit deaf, one voter short, until an election came
        // along -- and a restarted voter's timer firing before it hears
        // the leader is exactly how the refused campaign starts. Stepping
        // down and campaigning through [`Voter::campaign`] goes above the
        // refused ballot; the refused voter promises and follows. It costs
        // an election per refused campaign, bounded because the refused
        // voter then has this leader to follow, and holds its campaigns
        // back while it catches up (`Follower::campaign`).
        //
        // A leader by command whose store has frame ballots active steps down the
        // same way, and its campaign is for the domain's first one (TIP-0003,
        // Section 7).
        if self.leads()
            && (self.node.is_to_lead_by_frame()
                || self
                    .node
                    .machine()
                    .outranked()
                    .is_some_and(|refused| higher(&refused, &self.ballot)))
        {
            out.absorb(self.node.step_down(&self.ballot)?);
            if let Some((_, campaigned)) = self.campaign()? {
                out.absorb(campaigned);
            }
        }
        Ok(out)
    }

    /// Fence the store at this voter's ballot and feed back the queued
    /// transitions it refused, so no barrier waits for ever on work the
    /// old ballot can no longer make durable.
    fn fence(&mut self) -> Result<Outbound, DriveError> {
        // What is queued is lowered first, under the ballot it was made
        // under, as a node lowering each round would have (task-d47):
        // the fence refuses only the work of a ballot left behind, and
        // work this voter made before it promised was not. It is
        // journaled before the fence, not lent: the fence tests what is
        // still queued against the frontier the journal has reached, and
        // a group out on the appender's thread is in none (task-d54).
        let mut out = self.node.flush_journaled(&self.ballot)?;
        let refused = self
            .node
            .applier_mut()
            .store_mut()
            .fence(self.ballot)
            .map_err(|e| DriveError::Engine(format!("{e:?}")))?;
        self.fenced_at = Some(
            self.fenced_at
                .map_or(self.ballot, |fence| highest(fence, self.ballot)),
        );
        self.fenced += refused.len() as u64;
        out.absorb(self.node.on_fence_refused(refused, &self.ballot)?);
        Ok(out)
    }

    /// Local submissions waiting for a turn.
    pub fn waiting(&self) -> usize {
        self.ingress.depth()
    }

    /// Whether there is work the runtime should give this voter a turn
    /// for before it goes back to waiting on its sockets.
    pub fn has_work(&self) -> bool {
        self.ingress.depth() > 0 || self.node.machine().next_executable().is_some()
    }

    /// The first event of this incarnation.
    pub fn boot(
        &mut self,
        boot: BootId,
        incarnation: coord_types::ids::ReplicaIncarnation,
    ) -> Result<Outbound, DriveError> {
        let mut out = self.node.on_event(
            Event::Boot {
                boot_id: boot,
                incarnation,
            },
            &self.ballot,
        )?;
        out.absorb(self.learn_counted()?);
        Ok(out)
    }

    /// An authenticated frame from a peer.
    ///
    /// A candidate's `NewLeader` for a ballot above this voter's is
    /// adopted *before* the machine sees it (task-d01): the promise row
    /// the machine queues in reply is stamped with the ballot the store
    /// follows, and stamped with the old one it would be a promise
    /// recorded under a ballot this voter was leaving, which the fence at
    /// the new ballot refuses. If the machine does not promise after all
    /// -- a guard it applies and this does not -- the ballot goes back.
    ///
    /// Only a voter's frames get that far (design Section 10.1). An
    /// observer's or learner's link is peer access, never a vote, and its
    /// provenance still names a replica: everything below -- the ballot
    /// raised for a higher `NewLeader`, a promise answered with the won
    /// selection, a catch-up ask served, a floor or feature promise
    /// heard, the machines' own counting -- would take it for the voter
    /// that replica is. So a frame on any other role's provenance is
    /// dropped first, before it is even decoded.
    pub fn on_peer(
        &mut self,
        provenance: PeerProvenance,
        frame: Vec<u8>,
    ) -> Result<Outbound, DriveError> {
        if !provenance.is_voter() {
            return Ok(Outbound::default());
        }
        // What this voter acts on itself is below, and a leader's proposal
        // frame is none of it: the frame goes to the machine undecoded,
        // and the follower decodes it once (cost pass row 11). It is the
        // largest message a follower takes, one a turn of its leader's.
        let message = if coord_consensus::ProtocolMessage::is_proposal_frame(&frame) {
            None
        } else {
            coord_consensus::ProtocolMessage::decode(&frame).ok()
        };
        // A promise or report names the store it came from (task-d121,
        // C1): the first from a peer under an incarnation is recorded, and
        // waits for its row to be durable; one from another store than the
        // one recorded is refused, and nothing below sees it.
        let store = match &message {
            Some(coord_consensus::ProtocolMessage::Promise { store, .. }) => Some(*store),
            Some(coord_consensus::ProtocolMessage::ReportPage(page)) => Some(page.store),
            Some(coord_consensus::ProtocolMessage::FrameLog(FrameMessage::Report {
                store,
                ..
            })) => Some(*store),
            _ => None,
        };
        // The stores the installed Sync counted are known before a frame
        // is checked against them: a voter restarted before it learned
        // them would otherwise record a wiped peer's new store first.
        let mut out = self.learn_counted()?;
        // A candidate's `NewLeader`, and a Sync counting its leader's own
        // store, are checked against the row this voter holds for that
        // replica, and record none (C4): one naming another store is a
        // candidate wiped and initialized again under its identity, and is
        // refused, so this voter neither promises it nor installs its
        // selection. Without a row it goes on as before. A Sync that counts
        // no store for its leader (read from a version 3 row) goes on.
        let leader_store = match &message {
            Some(coord_consensus::ProtocolMessage::NewLeader { ballot, store, .. })
                if ballot.leader == provenance.from() =>
            {
                Some((
                    ballot.leader,
                    provenance.incarnation(),
                    *store,
                    crate::peer_store::Named::Candidate,
                ))
            }
            Some(sync) => crate::node::own_store(sync).map(|(leader, own)| {
                (
                    leader,
                    own.incarnation,
                    own.store,
                    crate::peer_store::Named::SyncLeader,
                )
            }),
            None => None,
        };
        if let Some((leader, incarnation, store, named)) = leader_store
            && self
                .node
                .refuses_leader_store(leader, incarnation, store, named)?
        {
            return Ok(out);
        }
        if let Some(store) = store
            && let Some((check, persisted)) = self.node.check_peer_store(
                provenance.from(),
                provenance.incarnation(),
                store,
                &self.ballot,
            )?
        {
            out.absorb(persisted);
            match check {
                crate::peer_store::Check::Pass => {}
                crate::peer_store::Check::Refused { .. } => return Ok(out),
                crate::peer_store::Check::Wait(barrier)
                | crate::peer_store::Check::Record { barrier, .. } => {
                    let held = self.held_peers.hold(barrier, provenance, frame);
                    self.node.count_unheld(held);
                    out.absorb(self.release_peers()?);
                    return Ok(out);
                }
            }
        }
        out.absorb(self.deliver_peer(provenance, frame, message)?);
        out.absorb(self.release_peers()?);
        Ok(out)
    }

    /// Learn the stores the Sync this voter is synchronized to counted,
    /// once its selection is held for a ballot it has not learned them for
    /// (task-d121, C1): it records each one it has no row for. It runs at boot,
    /// before any peer frame is checked, and after every step that can
    /// complete an install, and again after a failed row batch. The
    /// stores come from the selection the machine installed, which is
    /// ahead of the projection. Without its peer stores kept it tries
    /// again at the next step.
    fn learn_counted(&mut self) -> Result<Outbound, DriveError> {
        if self.node.peer_stores().is_none() {
            return Ok(Outbound::default());
        }
        // Every Sync whose row became durable, a superseded one's too: a
        // higher Sync installed in the same flush is the selection by the
        // time this runs, and nothing else names what the lower counted.
        // Each Sync is learned once, from here or from the selection
        // below: a disagreement is logged and counted per learning.
        let mut out = Outbound::default();
        let synced = self.node.machine().synced_counted().map(|(b, _)| b);
        for (ballot, counted) in self.node.take_durable_counted() {
            if self.learned_sync == Some(ballot) {
                continue;
            }
            out.absorb(
                self.node
                    .learn_peer_stores(ballot.leader, &counted, &self.ballot)?,
            );
            if synced == Some(ballot) {
                self.learned_sync = Some(ballot);
            }
            self.counted_unsettled.push((ballot, counted));
        }
        let Some((synced, counted)) = self.node.machine().synced_counted() else {
            return Ok(out);
        };
        if self.learned_sync == Some(synced) {
            return Ok(out);
        }
        let counted = counted.clone();
        self.learned_sync = Some(synced);
        if counted.is_empty() {
            return Ok(out);
        }
        out.absorb(
            self.node
                .learn_peer_stores(synced.leader, &counted, &self.ballot)?,
        );
        Ok(out)
    }

    /// Hand on the promises and reports held behind their peer's store
    /// row (task-d121, C1) once its batch is durable, in the order they
    /// came; drop those whose batch failed; the peer's next one is
    /// recorded again. Every step that can complete a Sync's install ends
    /// here, so the stores it counted are learned here too.
    fn release_peers(&mut self) -> Result<Outbound, DriveError> {
        let mut out = self.learn_counted()?;
        if self.held_peers.is_empty()
            && !self
                .node
                .peer_stores()
                .is_some_and(crate::peer_store::PeerStores::unsettled)
        {
            self.counted_unsettled.clear();
            return Ok(out);
        }
        let settled = self.node.settle_peer_stores();
        if !settled.failed.is_empty() {
            // A failed batch can be a learned row's: the Sync is still
            // installed, so its stores are learned again before anything
            // is checked against them, and so are a superseded Sync's.
            self.learned_sync = None;
            for (ballot, counted) in self.counted_unsettled.clone() {
                out.absorb(
                    self.node
                        .learn_peer_stores(ballot.leader, &counted, &self.ballot)?,
                );
            }
            out.absorb(self.learn_counted()?);
        }
        if !self
            .node
            .peer_stores()
            .is_some_and(crate::peer_store::PeerStores::unsettled)
        {
            self.counted_unsettled.clear();
        }
        for (provenance, frame) in self.held_peers.release(&settled) {
            let message = coord_consensus::ProtocolMessage::decode(&frame).ok();
            out.absorb(self.deliver_peer(provenance, frame, message)?);
        }
        Ok(out)
    }

    /// Promises and reports held behind their peer's store row
    /// (task-d121, C1).
    pub fn held_peers(&self) -> usize {
        self.held_peers.len()
    }

    /// A voter's frame past the store check: what this voter acts on
    /// itself, then the machine.
    fn deliver_peer(
        &mut self,
        provenance: PeerProvenance,
        frame: Vec<u8>,
        message: Option<coord_consensus::ProtocolMessage>,
    ) -> Result<Outbound, DriveError> {
        let before = self.ballot;
        // A frame ballot's Sync is its candidate's question too, for a voter that didn't
        // hear that one: the promise has to go under the new ballot as well.
        if let Some(
            coord_consensus::ProtocolMessage::NewLeader { ballot, .. }
            | coord_consensus::ProtocolMessage::FrameLog(
                coord_consensus::frames::wire::FrameMessage::Sync { ballot, .. },
            ),
        ) = &message
            && higher(ballot, &self.ballot)
        {
            self.set_ballot(*ballot);
        }
        // A voter this leader welcomed back (see [`Voter::welcome`]) has
        // promised its ballot: it is sent the selection the ballot was won
        // with, which it missed, and follows from there. A promise that
        // arrives after the campaign is won and from a voter that did get
        // the Sync is answered too; a second copy of the active ballot's
        // Sync changes nothing.
        let mut out = Outbound::default();
        if let Some(coord_consensus::ProtocolMessage::Promise {
            ballot, replica, ..
        }) = &message
            && *replica == provenance.from()
            && *ballot == self.ballot
            && self.leads()
            && let Some(decision) = self.node.won()
        {
            out.peer.push((
                PeerId {
                    replica: *replica,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                coord_consensus::ProtocolMessage::Sync(decision.clone()).encode(),
            ));
        }
        // A lagging voter's ask for this node's executed history is
        // answered from its durable rows, which the machine does not
        // hold (task-d08).
        if let Some(coord_consensus::ProtocolMessage::CatchUpRequest { ballot, after }) = &message {
            out.absorb(self.node.serve_catch_up(provenance.from(), *ballot, *after));
        }
        // A leader asking whether its ballot is still this voter's promise
        // is answered from the promise this voter holds, not by the
        // machine (task-d50). Only a promise of exactly that ballot, with
        // nothing higher in flight, is a yes; anything else is silence.
        if let Some(coord_consensus::ProtocolMessage::ReadConfirm { ballot, round }) = &message
            && provenance.from() == ballot.leader
            && self.node.machine().confirms_read(ballot)
        {
            out.peer.push((
                PeerId {
                    replica: ballot.leader,
                    incarnation: ReplicaIncarnation::ZERO,
                },
                coord_consensus::ProtocolMessage::ReadConfirmed {
                    ballot: *ballot,
                    round: *round,
                    replica: self.provenance.from(),
                }
                .encode(),
            ));
        }
        if let Some(coord_consensus::ProtocolMessage::ReadConfirmed {
            ballot,
            round,
            replica,
        }) = &message
            && *replica == provenance.from()
            && let Some(leading) = self.leading()
            && self.node.machine().configuration().is_voter(replica)
        {
            self.reads
                .on_confirmed(*replica, *ballot, *round, leading.slow_size);
        }
        // A peer's promise about a floor boundary is recorded from its own
        // link: the runtime's, like the checkpoint it names (task-d27).
        if let Some(coord_consensus::ProtocolMessage::FloorReadiness { readiness }) = &message {
            out.absorb(
                self.node
                    .hear_floor(provenance.from(), readiness, &self.ballot)?,
            );
        }
        // A peer's feature advertisement, prepare or activation is the
        // runtime's, like a floor promise (task-d99): the machines ignore
        // it, and it is taken only from the voter whose link it came on.
        if let Some(
            message @ (coord_consensus::ProtocolMessage::FeatureSupport { .. }
            | coord_consensus::ProtocolMessage::FeaturePrepare { .. }
            | coord_consensus::ProtocolMessage::FeaturePrepared { .. }
            | coord_consensus::ProtocolMessage::FeatureActivated { .. }
            | coord_consensus::ProtocolMessage::FeatureHeld { .. }),
        ) = &message
        {
            out.absorb(
                self.node
                    .hear_feature(provenance.from(), message, &self.ballot)?,
            );
            return Ok(out);
        }
        if self.node.by_frame() {
            if let Some(message) = message {
                let (from, incarnation) = (provenance.from(), provenance.incarnation());
                let ballot = self.ballot;
                out.absorb(self.node.hear_frame(from, incarnation, message, &ballot)?);
            }
        } else if let Some(message) = message
            .as_ref()
            .filter(|message| self.node.crossing_takes(message))
        {
            let (from, incarnation) = (provenance.from(), provenance.incarnation());
            self.node.hear_crossing(from, incarnation, message.clone());
        } else {
            out.absorb(self.node.on_event(
                Event::Peer(AuthenticatedPeerMessage::new(provenance, frame)),
                &self.ballot,
            )?);
        }
        if self.ballot != before {
            if self.node.machine().promised() == self.ballot {
                // Promised: what is still queued under the ballot this
                // voter left is refused now, as for its own campaign.
                out.absorb(self.fence()?);
            } else {
                self.set_ballot(before);
            }
        }
        out.absorb(self.follow_machine()?);
        Ok(out)
    }

    /// What this voter says about features at start (task-d99): its
    /// advertisement to every peer, and what it holds to its leader.
    pub fn feature_start(&mut self) -> Result<Outbound, DriveError> {
        self.node.feature_start(&self.ballot)
    }

    /// A new peer-plane link with `peer` came up (task-d99): what it said
    /// about features before is forgotten, and it is told this voter's. In a
    /// frame ballot a leader sends it again what it has not acknowledged, and a
    /// follower says again how far it is.
    pub fn peer_linked(&mut self, peer: ReplicaId) -> Result<Outbound, DriveError> {
        self.node.linked(peer, &self.ballot)
    }

    /// The link with `peer` refused a message of this voter's.
    pub fn peer_unsent(&mut self, peer: ReplicaId) {
        self.node.unsent(peer);
    }

    /// The leader's paced re-send of feature prepares and activations
    /// (task-d99).
    pub fn resend_features(&mut self) -> Result<Outbound, DriveError> {
        self.node.feature_resend(&self.ballot)
    }

    /// An operator's request to activate `feature` (task-d99).
    pub fn activate_feature(
        &mut self,
        feature: coord_types::formats::Feature,
    ) -> Result<
        Result<(crate::feature::Activation, Outbound), crate::feature::ActivateRefusal>,
        DriveError,
    > {
        self.node.activate_feature(feature, &self.ballot)
    }

    /// The features as this voter sees them, if it takes part (task-d99).
    pub fn feature_status(&self) -> Option<crate::feature::FeatureStatus> {
        self.node.features().map(crate::feature::Features::status)
    }

    /// A submission a collector made, from `origin`.
    ///
    /// The local route below uses this same function: past the door
    /// there is one path. `origin` is not part of that path -- it never
    /// reaches a machine and cannot change what a command is -- it only
    /// says where this command's evidence is owed.
    pub fn on_submission(
        &mut self,
        submitter: coord_types::wire_v1::PeerRole,
        frame: &coord_types::wire_v1::Frame,
        origin: Origin,
    ) -> Result<Result<Outbound, Refused>, DriveError> {
        let admitted = match admitted_from_submit(submitter, frame, self.origin.0, self.origin.1) {
            Ok(a) => a,
            Err(e) => return Ok(Err(Refused::NotAdmissible(e))),
        };
        // The identity the machine derives, taken from it (task-d60, step
        // 3), or derived the same way here where the machine refuses the
        // request before deriving it. A retry rebinds it: the same command
        // submitted again through another collector is owed to that one,
        // and a collector that went away is not owed anything.
        #[cfg(debug_assertions)]
        let expected = command_of(&admitted.frame);
        let early = if self.node.machine().takes_admission() {
            None
        } else {
            command_of(&admitted.frame)
        };
        // The domain's admission rate (task-d170): a leader with no token
        // left drops a submission of a command its table doesn't know, as
        // it drops one its full table has no room for, and the caller
        // retries it. One it knows is answered as before.
        let leads = self.node.machine().leads();
        if leads && (self.domain_rate.is_some() || self.reserve.is_some()) {
            let now = std::time::Instant::now();
            self.follow_reserve(now);
            let configured = self.domain_rate.as_mut().is_none_or(|r| r.allows(now));
            let reserved = self.reserve_rate.as_mut().is_none_or(|r| r.allows(now));
            if (!configured || !reserved)
                && !command_of(&admitted.frame).is_some_and(|c| self.node.machine().knows(&c))
            {
                match self.domain_rate.as_mut() {
                    Some(rate) if !configured => rate.refuse(),
                    _ => self.reserve_limited += 1,
                }
                return Ok(Ok(Outbound::default()));
            }
        }
        let entered_before = self.node.machine().entered();
        // A submission sent as answered on the release alone (task-d100,
        // step A) marks its command as the machine derives it, so the
        // proposal or acknowledgement this step leads to already knows
        // not to send the frontend anything, and the command is derived
        // once, by the machine (#204 review). One refused before its
        // command is held leaves no mark.
        if frame.version == coord_collector::VERSION_ANSWER_ON_RELEASE {
            self.node.mark_next_admitted();
        }
        // Relayed to this voter alone as the leader (task-d102, step B):
        // marked the same way, proposed with its payload if this voter
        // leads, and refused as `NotLeading` if it doesn't.
        if frame.version == coord_collector::VERSION_RELAYED {
            self.node.mark_next_relayed();
        }
        let out = self.node.on_event(Event::Admitted(admitted), &self.ballot);
        let proposed = self.node.machine().entered().saturating_sub(entered_before);
        for rate in [self.domain_rate.as_mut(), self.reserve_rate.as_mut()]
            .into_iter()
            .flatten()
        {
            rate.take(proposed);
        }
        let command = early.or_else(|| self.node.machine().admitted());
        #[cfg(debug_assertions)]
        debug_assert_eq!(command, expected, "the machine's command is the frame's");
        if let Some(command) = command {
            self.origins.remember(command, origin);
            self.node
                .stamp_submitted(command, std::time::Instant::now());
        }
        let mut out = out?;
        let asked = self.node.take_release_again();
        if !asked.is_empty() {
            let executed_by = self.node.machine().executed_through();
            for (command, key, admission) in asked {
                if self.release_again.len() >= ORIGINS {
                    self.release_again.pop_first();
                }
                self.release_again.insert(
                    command,
                    ReleaseAgain {
                        key,
                        admission,
                        executed_by,
                    },
                );
            }
            // A new entry may already be answerable.
            self.release_again_seen_at = None;
        }
        out.absorb(self.publish_releases_again());
        Ok(Ok(out))
    }

    /// Publish again the releases of marked commands a collector sent
    /// again (task-d100, step A), rebuilt from this node's retry record
    /// of each: the response, position, revision and result digest from
    /// the record, the epoch and ballot this voter leads at, and the
    /// admission digest the leader's table held. One whose record the
    /// projection does not hold yet waits for it, as a retry there does,
    /// until the projection has applied past where the command executed:
    /// a command refused at admission records nothing under its key, so
    /// its entry goes then (#204 review). None goes out once this voter
    /// no longer leads, and the collector then settles from its own
    /// node's record (task-d22).
    ///
    /// Called after every step that can move the projection; it pins a
    /// snapshot only when something waits and a projection commit has
    /// completed since it last looked. The
    /// fast-path label of a rebuilt release is `false`: nothing kept
    /// says which path decided it, and the collector compares only the
    /// position, revision, digest and bytes.
    pub fn publish_releases_again(&mut self) -> Outbound {
        let mut out = Outbound::default();
        if self.release_again.is_empty() {
            return out;
        }
        let Some(leading) = self.leading() else {
            self.release_again.clear();
            self.release_again_seen_at = None;
            return out;
        };
        // Only a projection commit changes what a snapshot shows, so one
        // is pinned again only once the completed frontier has moved
        // (#204 review), as the read barrier does (task-d58).
        let reader = self.node.applier().store().reader();
        let completed = reader.completed();
        if self.release_again_seen_at == Some(completed) {
            return out;
        }
        let Ok(gated) = reader.snapshot() else {
            return out;
        };
        self.release_again_lookups += 1;
        let applied = coord_storage::lowering::DurableMeta::read(gated.view())
            .map(|meta| meta.frontier.execution_position)
            .ok();
        let mut found = Vec::new();
        self.release_again.retain(|&command, waiting| {
            match coord_storage::retry::lookup(gated.view(), &waiting.key) {
                Ok(Some(record)) if record.command_id == command => {
                    found.push((command, waiting.admission, record));
                    false
                }
                // Applied past where it executed with no record of it:
                // refused at admission, and nothing here will release it
                // (#204 review). Its collector settles from its own
                // node, or is answered by its solicit's next step.
                Ok(None) => applied.is_none_or(|applied| applied < waiting.executed_by),
                // The key bound to another command: the domain executed
                // that one under it, and this one has nothing to release.
                Ok(Some(_)) => false,
                Err(_) => true,
            }
        });
        drop(gated);
        for (command, admission, record) in found {
            let Ok(established) = coord_core::capability::EstablishedResult::restore(
                coord_core::capability::EstablishedRecord {
                    command,
                    epoch: leading.ballot.epoch,
                    ballot: leading.ballot,
                    position: record.position,
                    result_digest: record.result_digest,
                    revision: record.revision,
                    fast_path: false,
                },
            ) else {
                continue;
            };
            let released = coord_core::capability::ReleasedResult::from_gate(
                established,
                record.response,
                false,
            )
            .with_admission(admission);
            if let Ok(frame) = coord_collector::release_frame(&released) {
                out.frontend.push(frame);
            }
        }
        self.release_again_seen_at = (!self.release_again.is_empty()).then_some(completed);
        // A release still waiting looks for its record in the next
        // commit, which is not held for a larger one (task-d86).
        if !self.release_again.is_empty() {
            self.node
                .applier_mut()
                .store_mut()
                .request_projection_commit();
        }
        out
    }

    /// What this voter leads, for the read barrier: `None` unless its
    /// machine is a leader that is leading (task-d50).
    fn leading(&self) -> Option<Leading> {
        match self.node.machine() {
            Machine::Leader(l) if l.is_leading() => {
                let quorum = l.config_quorum();
                Some(Leading {
                    ballot: quorum.ballot(),
                    index: l.read_index(),
                    slow_size: quorum.slow_size(),
                })
            }
            // A read waits for all that its log has: every decision before the
            // read came is among it, whoever counted the votes (rule 12).
            Machine::Frame(m) if m.leads() => Some(Leading {
                ballot: m.quorum().ballot(),
                index: Some(m.log_end()),
                slow_size: m.quorum().slow_size(),
            }),
            _ => None,
        }
    }

    /// The same, unless this voter's log has come to its configuration's
    /// end: a read that comes then may have to see what the next one has
    /// written (TIP-0003, rule 13).
    fn answers_reads(&self) -> Option<Leading> {
        let ended = matches!(self.node.machine(), Machine::Frame(m) if m.is_ended());
        self.leading().filter(|_| !ended)
    }

    /// Whether this voter leads a ballot in which it has proposed
    /// nothing yet (#320). Such a leader has no read index, so it refuses
    /// every read and every freshness ask (`ReadRefusal::NothingProposed`)
    /// until something is proposed. A read is ordered instead, which
    /// proposes; an ask is not, so the serve loop has the leader propose
    /// (it takes lease authority again).
    pub fn leads_with_nothing_proposed(&self) -> bool {
        self.leading().is_some_and(|l| l.index.is_none())
    }

    /// A current read a collector sent this voter as the leader it
    /// follows, from `origin` (task-d50; design Section 6.3).
    ///
    /// Held, or refused at once; either way the answer goes back in
    /// [`Outbound::reads`]. A frame that does not decode as a read is
    /// dropped: the collector that sent it orders the read when its
    /// deadline passes.
    pub fn on_read(
        &mut self,
        frame: &coord_types::wire_v1::Frame,
        origin: Origin,
        now: MonotonicMillis,
    ) -> Outbound {
        let mut out = Outbound::default();
        let Ok(read) = decode_read(frame) else {
            return out;
        };
        let leading = self.answers_reads();
        if let Err(refused) = self.reads.admit(origin, read, leading, now) {
            let (origin, answer) = *refused;
            push_answer(&mut out, origin, &answer);
            return out;
        }
        out.absorb(self.pump_reads(now));
        out
    }

    /// A freshness ask a voter's frontend sent this voter as the leader
    /// it follows, from `origin` (#320).
    ///
    /// Held at the read barrier as a read is, and answered on a read's
    /// two conditions with the position this leader had executed
    /// through then; or refused at once. Either way the answer goes back
    /// in [`Outbound::reads`]. A frame that does not decode as an ask is
    /// dropped: the frontend that sent it asks again.
    pub fn on_freshness_ask(
        &mut self,
        frame: &coord_types::wire_v1::Frame,
        origin: Origin,
        now: MonotonicMillis,
    ) -> Outbound {
        let mut out = Outbound::default();
        let Ok(ask) = decode_freshness(frame) else {
            return out;
        };
        let leading = self.answers_reads();
        if let Err((origin, answer)) = self.reads.admit_ask(origin, ask, leading, now) {
            push_freshness(&mut out, origin, &answer);
            return out;
        }
        out.absorb(self.pump_reads(now));
        out
    }

    /// When the round a read this leader holds waits for may start, if it
    /// waits on [`crate::reads::ROUND_SPACING_MILLIS`]: the serve loop
    /// wakes then, since on an idle domain nothing else arrives to pump
    /// the reads.
    pub fn next_read_round_at(&self) -> Option<MonotonicMillis> {
        self.answers_reads()
            .and_then(|l| self.reads.next_round_at(l.ballot))
    }

    /// Move the reads this voter holds along (task-d50): start the
    /// confirmation round a newly arrived read needs, answer every read
    /// whose round confirmed, whose index executed and whose snapshot
    /// reached it, and refuse what can no longer be served.
    ///
    /// Called after anything that can move one of those: a read, a
    /// confirmation, an execution, a materialization, a turn.
    pub fn pump_reads(&mut self, now: MonotonicMillis) -> Outbound {
        // A materialization may also be what a release published again
        // waited for (task-d100, step A).
        let mut out = self.publish_releases_again();
        if !self.reads.holds_any() {
            self.reads_behind_at = None;
            return out;
        }
        let leading = self.answers_reads();
        if let Some(l) = leading
            && let Some(round) = self.reads.round_to_start(l.ballot, l.slow_size, now)
        {
            let frame = coord_consensus::ProtocolMessage::ReadConfirm {
                ballot: l.ballot,
                round,
            }
            .encode();
            for voter in self.node.machine().configuration().voters() {
                if *voter == l.ballot.leader {
                    continue;
                }
                out.peer.push((
                    PeerId {
                        replica: *voter,
                        incarnation: ReplicaIncarnation::ZERO,
                    },
                    frame.clone(),
                ));
            }
        }
        // The freshness asks first (#320): they share the reads' rounds,
        // and `take_due` drops the rounds that have aged out.
        let machine = self.node.machine();
        let executed = machine.executed_through();
        let answers = self.reads.take_due_asks(
            leading,
            now,
            |index| machine.executed_below(index),
            executed,
        );
        for (origin, answer) in answers {
            push_freshness(&mut out, origin, &answer);
        }
        let machine = self.node.machine();
        let (due, refused) = self.reads.take_due(
            leading,
            now,
            |index| machine.executed_below(index),
            executed,
        );
        for (origin, answer) in refused {
            push_answer(&mut out, origin, &answer);
        }
        // One view for every read due in this pump (task-d58): each is
        // due because everything below its index executed, so a view
        // taken now covers all of them, and pinning one per read was a
        // read transaction and a metadata read each. No view (the
        // projection is mid-commit, or quarantined) holds them all again,
        // as a view behind their position does.
        //
        // The view is the projection's snapshot with the groups in flight
        // laid over it that a release has already disclosed
        // (`Applier::read_view`; #185, lead 17:43): the journaled ones, and
        // where results are released at execution every one handed off. So
        // a read is answerable once its index is in the journal, or there
        // executed, not once the projection has committed that far,
        // and it asks for no commit: the reads' asks were what cut the
        // leader's held commits short, 71% of them at 120 callers and 98%
        // at 30.
        //
        // A read can still be due before it is answerable: its index in
        // the group still open, or in one whose append is still out where
        // results wait for that.
        // Between the two every pump would take a view only to find it
        // behind. So once one was behind, none is taken again until the
        // projection's completed frontier or the readable position has
        // moved from what it read before that one: nothing else changes
        // what the view shows. Moved either way, as a reattached
        // projection's could, a new view is taken.
        let reaches = (
            self.node.applier().store().reader().completed(),
            self.node.applier().readable_through(),
        );
        let gated = if due.is_empty() || self.reads_behind_at == Some(reaches) {
            None
        } else {
            self.node.applier().read_view().ok()
        };
        let mut again = Vec::new();
        for held in due {
            let retry_key = held.read.request.retry_key;
            let ballot = held.read.ballot;
            let evaluated = gated
                .as_ref()
                .map_or(Evaluated::NotYet, |gated| evaluate(gated, &held));
            match evaluated {
                Evaluated::Served(response) => {
                    self.reads.served(&held, now);
                    push_answer(
                        &mut out,
                        held.origin,
                        &ReadAnswerV1 {
                            retry_key,
                            ballot,
                            outcome: ReadOutcomeV1::Served { response },
                        },
                    );
                }
                Evaluated::NotYet => again.push(held),
                Evaluated::NotServable => {
                    self.reads.refused();
                    push_answer(
                        &mut out,
                        held.origin,
                        &crate::reads::refusal(retry_key, ballot, ReadRefusal::NotServable),
                    );
                }
            }
        }
        if gated.is_some() {
            self.reads.pinned(again.len());
            self.reads_behind_at = (!again.is_empty()).then_some(reaches);
        }
        for held in again.into_iter().rev() {
            self.reads.hold_again(held);
        }
        out
    }

    /// What the read barrier has done since boot (task-d50).
    pub fn read_counts(&self) -> crate::reads::ReadCounts {
        self.reads.counts
    }

    /// Marked commands whose release waits to be published again
    /// (task-d100, step A; diagnostic).
    pub fn releases_waiting(&self) -> usize {
        self.release_again.len()
    }

    /// How many projection snapshots the waiting releases have been
    /// looked up in (diagnostic): one per completed projection commit
    /// at most, while anything waits.
    pub fn release_lookups(&self) -> u64 {
        self.release_again_lookups
    }

    /// Where this command's evidence is owed, if this voter admitted it.
    pub fn origin_of(&self, command: &CommandId) -> Option<Origin> {
        self.origins.get(command)
    }

    /// Take up to `budget` local submissions and give the voter its turn
    /// on each.
    ///
    /// Bounded on purpose. The runtime interleaves this with the peer
    /// plane, its timers and its recovery, so a collector that can fill
    /// the ingress faster than the voter empties it slows the voter down
    /// rather than deciding what else the voter does not get to do.
    ///
    /// A refused frame is counted and dropped. It never reached a
    /// machine, so there is nothing to undo and nothing to answer: the
    /// caller that sent it is waiting on evidence that will not come,
    /// which is the same thing that happens to a submission a remote
    /// voter refuses.
    pub fn serve_local(&mut self, budget: usize) -> Result<(Outbound, Vec<Refused>), DriveError> {
        let mut out = Outbound::default();
        let mut refused = Vec::new();
        for bytes in self.ingress.take(budget) {
            match parse(&bytes) {
                Err(e) => {
                    self.refused += 1;
                    refused.push(Refused::Malformed(e));
                }
                Ok(frame) => {
                    match self.on_submission(self.ingress.submitter(), &frame, Origin::Local)? {
                        Ok(round) => {
                            self.admitted += 1;
                            out.absorb(round);
                        }
                        Err(why) => {
                            self.refused += 1;
                            refused.push(why);
                        }
                    }
                }
            }
        }
        Ok((out, refused))
    }

    /// Apply every command whose turn has come.
    /// Take what this voter's machine refused since the last call.
    pub fn take_rejections(&mut self) -> Vec<String> {
        self.node.take_rejections()
    }

    /// Propose one of the service's own commands (an expiry candidate,
    /// a lease authority epoch). Nothing happens unless this replica
    /// leads, and nothing but those two operations may travel this way.
    pub fn propose_service(&mut self, frame: &[u8]) -> Result<Outbound, DriveError> {
        self.node.propose_service(frame, &self.ballot)
    }

    /// Whether this replica is holding a command it knows by identity
    /// and not by content.
    pub fn wants_payloads(&self) -> bool {
        self.node.wants_payloads()
    }

    /// How many commands this replica knows by identity and not by
    /// content, counted to the most one ask is for (task-d109).
    pub fn missing_payloads(&self) -> usize {
        self.node.missing_payloads()
    }

    /// How many payload transfers a peer has answered this replica
    /// with.
    pub fn payloads_answered(&self) -> u64 {
        self.node.payloads_answered()
    }

    /// How many payload requests this voter's machine sent, the ones it
    /// made by itself included (a campaign's next batch).
    pub fn payload_asks(&self) -> u64 {
        self.node.payload_asks()
    }

    /// What this voter's re-sends did since boot (task-d49).
    pub fn resend_counts(&self) -> coord_consensus::ResendCounts {
        self.node.resend_counts()
    }

    /// Send this ballot's voters, again, the proposals they have not voted
    /// on. Only a leader sends anything (task-d07).
    pub fn resend_proposals(&mut self) -> Result<Outbound, DriveError> {
        self.node.resend_proposals(&self.ballot)
    }

    /// Ask this ballot's leader for the payloads this replica lacks.
    pub fn request_payloads(&mut self) -> Result<Outbound, DriveError> {
        let leader = self.ballot.leader;
        self.node.request_payloads(leader, &self.ballot)
    }

    /// Ask the voters that promised this voter's campaign for the report
    /// pages that have not arrived (task-d28).
    pub fn request_report_pages(&mut self) -> Result<Outbound, DriveError> {
        self.node.request_report_pages(&self.ballot)
    }

    /// End this voter's campaign's wait for the reports it hasn't read
    /// (task-d120): `coordd`'s bound passed.
    pub fn end_report_wait(&mut self) -> Result<Outbound, DriveError> {
        self.node.end_report_wait(&self.ballot)
    }

    /// Ask a peer for the commands it executed after this voter's
    /// frontier, when `pacer` says it is time (task-d08): the leader
    /// first, then the other voters in turn.
    pub fn catch_up(
        &mut self,
        pacer: &mut crate::catch_up::Pacer,
        now: std::time::Instant,
    ) -> Result<Outbound, DriveError> {
        let answers = self.node.catch_up_answers_since_start();
        let machine = self.node.machine();
        let standing = crate::catch_up::Standing {
            executed: machine.executed_through(),
            holds: machine.holds_unexecuted(),
            backlog: || machine.decided_unexecuted_held(),
            busy: machine.catching_up(),
            chain: machine.catch_up_chain_open(),
            pages: machine.catch_up_counts().0,
            answers,
            can_ask: machine.can_ask_catch_up(),
            leads: machine.leads(),
        };
        let voters: Vec<ReplicaId> = machine.identity().voters.iter().copied().collect();
        let me = self.ingress.replica();
        match pacer.due(now, standing, me, self.ballot.leader, &voters) {
            Some(donor) => self.node.request_catch_up(donor, &self.ballot),
            None => Ok(Outbound::default()),
        }
    }

    /// The command execution is waiting for a payload for, if any.
    pub fn awaiting(&self) -> Option<coord_types::CommandId> {
        self.node.awaiting()
    }

    /// Whether this replica currently leads its ballot.
    pub fn leads(&self) -> bool {
        self.node.machine().leads()
    }

    /// Apply every command whose turn has come as a staged group, journal
    /// it with what this voter's rounds left queued, and hand out what
    /// that released (task-d47, [`Node::stage`], [`Node::flush`]). A
    /// runtime lowering in groups calls this, then [`Voter::finish`],
    /// rather than [`Voter::execute`], once it has no more events ready.
    pub fn flush(&mut self) -> Result<Outbound, DriveError> {
        // The ready commands are staged first, so their batches and the
        // protocol's share one journal append; what that releases is
        // handed out here, before the group's projection commit, and the
        // group's results by [`Voter::finish`] after it.
        let mut out = self.node.stage(&self.ballot)?;
        out.absorb(self.node.flush(&self.ballot)?);
        out.absorb(self.follow_frames()?);
        out.absorb(self.release_peers()?);
        Ok(out)
    }

    /// In a frame ballot, a batch that became durable can move the machine to a
    /// higher ballot: a leader promises one only once its own log is durable.
    /// The voter follows at once, so that the promise's row goes to the journal
    /// under its own ballot.
    fn follow_frames(&mut self) -> Result<Outbound, DriveError> {
        if self.node.by_frame() && self.node.machine().promised() != self.ballot {
            return self.follow_machine();
        }
        Ok(Outbound::default())
    }

    /// Materialize the execution group a [`Voter::flush`] staged and hand
    /// out its results (task-d47).
    pub fn finish(&mut self) -> Result<Outbound, DriveError> {
        let mut out = self.node.finish(&self.ballot)?;
        out.absorb(self.follow_frames()?);
        out.absorb(self.release_peers()?);
        Ok(out)
    }

    /// Take back what a pipelined store's materializer has committed and
    /// hand out what it released (task-d52, [`Node::settle`]). The runtime
    /// calls this when the materializer's waker fires.
    pub fn settle(&mut self) -> Result<Outbound, DriveError> {
        let mut out = self.node.settle(&self.ballot)?;
        out.absorb(self.follow_frames()?);
        out.absorb(self.release_peers()?);
        Ok(out)
    }

    /// Whether [`Voter::flush`] has anything to do: batches queued, a
    /// command to apply, a leader's proposals waiting for the turn's
    /// frame (task-d102), or a leader's commit frontier waiting for the
    /// turn's end (#242 follow-up).
    ///
    /// Batches queued behind a journal append that is out are not owed a
    /// flush (task-d54): nothing can be journaled until the append is
    /// back, and the appender's wake ([`Voter::settle`]) journals them
    /// then. Owed one, the runtime would flush in a loop that moves
    /// nothing. The same goes for executions held for the next
    /// acceptance's append ([`coord_storage::AppendHold`]), until the hold
    /// runs out ([`Voter::append_due`]).
    pub fn owes_flush(&self) -> bool {
        (self.queued() > 0 && !self.appending() && !self.node.applier().store().append_held())
            || self.node.can_execute()
            || self.node.machine().frames_queued()
            || self.node.machine().frontier_owed()
    }

    /// When an append held for a larger group is due
    /// ([`coord_storage::AppendHold`]): the runtime wakes then, and
    /// [`Voter::owes_flush`] says so. `None` when nothing is held.
    pub fn append_due(&self) -> Option<std::time::Instant> {
        self.node.applier().store().append_due()
    }

    /// Whether a journal append is out on the appender's thread, its
    /// outcome not yet taken back (task-d54).
    pub fn appending(&self) -> bool {
        self.node.applier().store().appending()
    }

    /// Batches this voter submitted and has not lowered yet.
    pub fn queued(&self) -> usize {
        self.node.applier().store().queued()
    }

    /// Apply every command whose turn has come.
    pub fn execute(&mut self) -> Result<Outbound, DriveError> {
        let mut out = self.node.execute(&self.ballot)?;
        out.absorb(self.release_peers()?);
        Ok(out)
    }
}

/// Whether `table` knows `command` as more than a placeholder: entered,
/// retired, or decided as nothing (task-d170). A submission of it is a
/// retry, or a relay's ask for evidence, that a leader answers without a
/// new proposal, so the domain's admission rate lets it through.
pub(crate) fn known_to(table: &coord_consensus::CommandTable, command: &CommandId) -> bool {
    table.is_initialized(command) || table.retired(command) || table.decided_nothing(command)
}

/// The command a request frame is the submission of.
///
/// Derived from the request's own identity, exactly as the machine
/// derives it, so the two cannot disagree about which command a frame
/// became.
fn command_of(frame: &[u8]) -> Option<CommandId> {
    let coord_types::wire_v1::MessageV1::Request(request) =
        coord_types::wire_v1::decode(&parse(frame).ok()?).ok()?
    else {
        return None;
    };
    request.command().ok().map(|(_, command)| command)
}

/// A bounded map of command to collector.
mod alloc_map {
    use std::collections::{BTreeMap, VecDeque};

    use coord_types::CommandId;

    use super::Origin;

    /// Commands this voter admitted, and where each one's evidence is
    /// owed, oldest forgotten first.
    #[derive(Debug)]
    pub struct Origins {
        by_command: BTreeMap<CommandId, Origin>,
        order: VecDeque<CommandId>,
        bound: usize,
    }

    impl Origins {
        pub fn new(bound: usize) -> Self {
            Origins {
                by_command: BTreeMap::new(),
                order: VecDeque::new(),
                bound: bound.max(1),
            }
        }

        /// Bind `command` to `origin`, replacing any earlier binding.
        pub fn remember(&mut self, command: CommandId, origin: Origin) {
            if self.by_command.insert(command, origin).is_none() {
                self.order.push_back(command);
            }
            while self.order.len() > self.bound {
                if let Some(old) = self.order.pop_front() {
                    self.by_command.remove(&old);
                }
            }
        }

        pub fn get(&self, command: &CommandId) -> Option<Origin> {
            self.by_command.get(command).copied()
        }
    }
}

/// One frame, through the reader the transport uses.
///
/// The same bounded reader and the same class limits, so a local
/// submission cannot be a frame a peer would have been refused for
/// sending. Trailing bytes are an error: one offer is one frame.
fn parse(bytes: &[u8]) -> Result<coord_types::wire_v1::Frame, WireError> {
    let mut reader = FrameReader::new();
    reader.push(bytes)?;
    let frame = reader.next_frame()?.ok_or(WireError::LengthBelowMinimum {
        length: bytes.len() as u32,
    })?;
    reader.finish()?;
    Ok(frame)
}

/// Whether `a` is a higher ballot than `b` of the same epoch.
fn higher(a: &Ballot, b: &Ballot) -> bool {
    a.compare_same_epoch(b) == Some(core::cmp::Ordering::Greater)
}

/// The higher of two ballots of the same epoch; `a` if they are not
/// comparable.
fn highest(a: Ballot, b: Ballot) -> Ballot {
    if higher(&b, &a) { b } else { a }
}

/// Queue `answer` for `origin`'s collector.
fn push_answer(out: &mut Outbound, origin: Origin, answer: &ReadAnswerV1) {
    if let Ok(frame) = read_answer_frame(answer) {
        out.reads.push((origin, frame));
    }
}

/// Queue a freshness ask's answer for `origin`'s frontend (#320), on
/// the way a read's answer goes.
fn push_freshness(out: &mut Outbound, origin: Origin, answer: &FreshnessAnswerV1) {
    if let Ok(frame) = freshness_answer_frame(answer) {
        out.reads.push((origin, frame));
    }
}

#[cfg(test)]
mod domain_rate_tests {
    use coord_consensus::{CommandTable, NOTHING_ADMISSION};
    use coord_types::CommandId;

    /// task-d170 (Astra on #474): a command decided as nothing, held or
    /// retired, is known, so a retry of it reaches the machine and gets
    /// its `DecidedNothing` answer; one never seen is not.
    #[test]
    fn a_command_decided_as_nothing_is_known() {
        let c = CommandId(coord_types::identity::Digest32([3; 32]));
        let mut table = CommandTable::new();
        assert!(!super::known_to(&table, &c), "never seen");
        table
            .initialize(c, NOTHING_ADMISSION, vec![b"k".to_vec()])
            .expect("room");
        assert!(super::known_to(&table, &c), "entered as nothing");
        table.accept(c, Vec::new()).expect("accepted");
        table.commit(c).expect("committed");
        assert!(table.decided_nothing(&c));
        assert!(super::known_to(&table, &c), "decided as nothing");
        assert!(!super::known_to(
            &table,
            &CommandId(coord_types::identity::Digest32([4; 32]))
        ));
    }
}
