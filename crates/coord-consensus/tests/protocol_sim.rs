//! task-d30: the real replica machines in a deterministic simulator, under
//! a protocol oracle.
//!
//! `Leader` and `Follower` run as they run in `coordd`: full learning, the
//! role changes a won campaign or a deposition asks for, restarts rebuilt
//! from durable rows only, and the leader's re-send. Around them, one seeded
//! schedule decides every interleaving:
//!
//! * the network delivers in any order, loses, duplicates, and holds some
//!   messages back until a later ballot (old-ballot messages);
//! * each node's journal completes its batches in submission order at
//!   times of the schedule's choosing, and a crash loses whatever is not
//!   durable;
//! * nodes crash, restart and campaign at random.
//!
//! The protocol oracle checks, after every step:
//!
//! 1. **One order.** Every replica executes a prefix of one sequence.
//! 2. **Promises never lowered.** A node's durable promise row never
//!    decreases and is never below a ballot it published `Promise` for.
//! 3. **Decisions keep their dependencies.** A command has one dependency
//!    set: the one a shadow collector learned it with from the evidence
//!    sent to the frontend (`VoteSet::learned`, as the collector does), and
//!    the one every replica executed it with.
//! 4. **No halt.** No replica stops on two decisions of one command, a
//!    recovery cycle, or incompatible accepted copies.
//! 5. **Budgets** (task-d33). Every limit of the resource contract (design
//!    Section 13.1) the machines hold, checked at its peak after every
//!    step: table records and tombstones, held proposals, the ledger and
//!    retry-key bindings, report pages and assemblies, the work of
//!    installing a Sync, the size of a Sync, a frame and a journal record.
//! 6. **Progress after healing** (task-d33). Once the faults stop and
//!    admission pauses -- every node restarted, the live ones too, no loss, no duplication,
//!    nothing held back, campaigns only as `coordd`'s election makes them --
//!    every admitted command settles and every voter executes as far as
//!    the others, within a budget of steps. A command settles as the
//!    collector settles it: learned from the evidence, answered from a
//!    record of its execution, or refused for another command bound under
//!    its retry key that executed. The frontend offers what has not
//!    settled again, as the collector re-offers (design Section 5.5, O1).
//!    Only with catch-up on: without it a voter left behind has no means
//!    to heal, and the sweep without catch-up holds oracles 1 to 5
//!    (task-d71).
//! 7. **Released results** (task-d90). A result is released as soon as a
//!    voter executes its command in memory, the earliest the release rule
//!    of design Section 4.5 ("Releasing before the execution group is
//!    durable") may, and every execution of that command anywhere, before
//!    a crash or after one, and once healed, gives the same `ResponseV1`
//!    bytes. A response here is a function of the order (its position, the
//!    command before it on its key, and how many came before it there), as
//!    a put's revision and previous value are, so an execution anywhere
//!    else in a voter's order gives other bytes.
//! 8. **Forgetting by the journal** (task-d90, point 2). A voter forgets a
//!    command only once its execution is durable there.
//! 9. **Each vote on its payload row** (task-d90, point 4). A fast or slow
//!    acknowledgement a voter sends, a leader's own proposal once its batch
//!    is durable, and a report entry it names a payload present in, rest
//!    on the command's payload row durable at that voter. And the converse,
//!    which the selection rests on: a pre-acceptance a selection leaves out
//!    for want of a payload at every reporter was never decided, unless a
//!    voter executed it durably. Those exempt ones are counted apart
//!    (`left_out_executed`), since they rest on catch-up instead.
//!
//! Scenarios are the checklist's failure-test matrix rows 1 to 5, 9, 10,
//! 12 and 14, and rows 16 and 17, which are row 9's with acknowledgements
//! between followers lost (task-d77), at three and five voters, with table
//! capacity 32. `PROTOCOL_SIM_PEER_ACK_LOSS` (parts per million) sets
//! that loss in every row (task-d78), as the weekly sweep does. Seeds that
//! once failed are kept in `fixtures/protocol_sim/seeds.json`, with the
//! catch-up and the loss they were found under, and replayed on every run.
//!
//! Rows 19 to 22 are task-d90's. In every other row a node flushes its
//! journal before it executes, and an execution is durable as it is taken,
//! as the models apply. In row 19 an execution's group joins the journal
//! behind the batches before it, as `coordd`'s does, and is durable only
//! when the journal reaches it; the machines count it durable then, as
//! `coordd`'s node reports it (`executions_durable_through`). One voter's
//! journal at a time is slow to reach its groups, so executions pile up
//! ahead of their durability, and every voter is crashed at once at each
//! cut between a decision, the release of its result and its group's
//! durability. Its table capacity is 8, so a voter's executions past a
//! command reach the window it forgets past. Row 20 is oracle 9's sweep.
//! Row 21 fails a follower's batch of a payload row and its dependency
//! row, so a later vote's batch can write the dependency row alone, and
//! crashes a follower while it writes the payload row of such a record.
//! Row 22 is row 19's late execution with the leader crashed inside
//! task-d89's window: after it counted a fast quorum over its own
//! proposal, before that proposal's batch is durable. With the gate
//! removed from `Leader::learn` it fails (five voters, seeds 3 and 5, in
//! CI's twelve), and its kept seeds replay those failures; row 19, which
//! never crashes the leader there, passes without the gate. Rows 19 and
//! 20 each have a negative
//! control that must fail: row 19's machines counting executions durable
//! as they are taken, and row 20's followers' payload rows dropped on their
//! way to the store.
//!
//! task-d98's leader sends its proposal before its batch is durable, to
//! the followers that cannot make a fast quorum from it. Rows 1 and 2 run
//! every seed again with it on and with the three faults that reach it: a
//! leader journal that lags its followers', and the leader crashed, or
//! deposed (cut off while a follower campaigns, then joined again), while
//! a proposal it sent early is not durable. Row 18 is those faults more
//! often, with more loss. Its negative control sends the early copy to the
//! fast-set followers too, and must fail: at three voters one of them then
//! commits over a vote the leader may lose.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Once;

#[cfg(debug_assertions)]
use coord_consensus::recovery::premises::Decision;
use coord_consensus::rows::{DEPENDENCY_TAG, PROPOSAL_TAG};
use coord_consensus::{
    AppliedOutcome, BallotConfiguration, CommandRecord, ConfigurationIdentity, FastAck, Follower,
    FollowerConfig, FollowerRejection, Leader, LeaderConfig, Learned, LearningMode, Phase,
    ProtocolMessage, RecoveryError, ReplicaRole, SlowAck, SyncDecision, SyncEntry, Vote, VoteSet,
    decode_dependency, decode_payload, decode_promise, decode_proposal, decode_sync,
};
use coord_core::capability::{AdmissionReceipt, AttestedAdmission, VerifierToken};
use coord_core::effect::{BarrierId, BootId, Effect, PeerId};
use coord_core::event::{
    AdmittedRequest, AuthenticatedPeerMessage, Event, PeerProvenance, StorageEvent,
};
use coord_core::machine::DeterministicMachine;
use coord_sim::rng::NamedStreams;
use coord_sim::storage::StorageModel;
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::wire_v1::{MessageV1, RequestV1};
use coord_types::{CommandId, RetryKey};
use serde::Deserialize;

const CAPACITY: usize = 32;

const FRONTEND: PeerId = PeerId {
    replica: ReplicaId([0xf0; 16]),
    incarnation: ReplicaIncarnation::ZERO,
};

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

/// Whether `ballot` is behind `promised`, as `coordd`'s store compares a
/// submission's stamp with its fence.
fn obsolete(ballot: &Ballot, promised: &Ballot) -> bool {
    match ballot.compare_same_epoch(promised) {
        Some(order) => order.is_lt(),
        None => ballot.epoch < promised.epoch,
    }
}

fn ballot(number: u64, leader: u8) -> Ballot {
    Ballot {
        epoch: epoch(),
        number,
        leader: r(leader),
    }
}

fn identity(me: u8, n: u8) -> ConfigurationIdentity {
    ConfigurationIdentity {
        cluster: ClusterId([1; 16]),
        domain: DomainId([2; 16]),
        epoch: epoch(),
        voters: (0..n).map(r).collect(),
        replica: r(me),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
        store: coord_types::ids::StoreInstanceId(r(me).0),
        role: ReplicaRole::Voter,
    }
}

fn quorum(b: Ballot, n: u8) -> BallotConfiguration {
    BallotConfiguration::c2_default(epoch(), b, (0..n).map(r).collect()).unwrap()
}

/// Whether a run fences each voter's store at its promises
/// ([`Knobs::fence`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fence {
    On,
    Off,
    /// On for the seeds [`fenced_seed`] picks, about half of them: a row
    /// run from the environment, with `PROTOCOL_SIM_FENCE` unset.
    BySeed,
}

impl Fence {
    /// The fence `PROTOCOL_SIM_FENCE` asks for: `0` none, `1` every
    /// seed, unset or empty half the seeds by their hash. Any other value
    /// is refused, so a misspelt leg can't run fenced under a fence-off
    /// name.
    fn from_env(value: Option<&str>) -> Self {
        match value {
            None | Some("") => Self::BySeed,
            Some("0") => Self::Off,
            Some("1") => Self::On,
            Some(other) => panic!("PROTOCOL_SIM_FENCE is {other:?}: it must be 0, 1 or unset"),
        }
    }

    /// Whether a run of `seed` is fenced.
    fn on(self, seed: u64) -> bool {
        match self {
            Self::On => true,
            Self::Off => false,
            Self::BySeed => fenced_seed(seed),
        }
    }
}

impl From<bool> for Fence {
    fn from(on: bool) -> Self {
        if on { Self::On } else { Self::Off }
    }
}

/// Whether [`Fence::BySeed`] fences `seed`: the low bit of splitmix64's
/// finalizer over the seed, fixed so a failing seed replays with the
/// fence it ran with. It depends on the seed alone, not on the row or
/// the size, so `PROTOCOL_SIM_ONE` replays it the same way.
fn fenced_seed(seed: u64) -> bool {
    let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    z & 1 == 1
}

/// The hash is fixed, fences about half the seeds, and leaves seed 1853
/// fenced, so the default sweep doesn't reach row 21's seed 1853
/// unfenced and #313's T2 leg needs `PROTOCOL_SIM_FENCE=0`.
/// `PROTOCOL_SIM_FENCE` takes `0`, `1` or nothing, and refuses the rest.
#[test]
fn the_fence_by_seed_is_fixed_and_fences_about_half() {
    let fenced: Vec<u64> = (0..16).filter(|s| fenced_seed(*s)).collect();
    assert_eq!(fenced, [0, 1, 3, 7, 11, 12, 13, 15]);
    assert_eq!((0..1000).filter(|s| fenced_seed(*s)).count(), 496);
    assert!(fenced_seed(1853));
    assert!(Fence::BySeed.on(0) && !Fence::BySeed.on(2));
    assert!(Fence::On.on(2) && !Fence::Off.on(0));

    assert_eq!(Fence::from_env(None), Fence::BySeed);
    assert_eq!(Fence::from_env(Some("")), Fence::BySeed);
    assert_eq!(Fence::from_env(Some("0")), Fence::Off);
    assert_eq!(Fence::from_env(Some("1")), Fence::On);
    let refused = quietly(|| Fence::from_env(Some("off"))).unwrap_err();
    assert!(panic_text(&*refused).contains("PROTOCOL_SIM_FENCE is \"off\""));

    // A run resolves its fence once, from its seed.
    let knobs = Knobs {
        fence: Fence::BySeed,
        ..Knobs::row(21)
    };
    assert_eq!(Sim::new(3, knobs, 0).knobs.fence, Fence::On);
    assert_eq!(Sim::new(3, knobs, 2).knobs.fence, Fence::Off);
    let knobs = Knobs {
        fence: Fence::Off,
        ..Knobs::row(21)
    };
    assert_eq!(Sim::new(3, knobs, 0).knobs.fence, Fence::Off);
}

/// The knobs of one scenario. Rates are per million draws.
#[derive(Clone, Copy, Debug)]
struct Knobs {
    /// Checklist matrix row.
    row: u8,
    /// Steps per run.
    steps: u32,
    /// Commands admitted over the run.
    commands: u64,
    /// Commands admitted by one admission action.
    burst: u64,
    /// Chance per step of an admission action.
    admit: u32,
    /// Chance each node is given an admission (a node left out learns
    /// the payload from a peer).
    reach: u32,
    /// Admit at the followers first and at the leader only later.
    followers_first: bool,
    /// Chance an admission is presented again later (a retry).
    retry: u32,
    /// Message loss, duplication, and hold-back until a later ballot.
    loss: u32,
    dup: u32,
    hold: u32,
    /// Crash, restart and campaign chances per step.
    crash: u32,
    restart: u32,
    campaign: u32,
    /// Crash the node that currently leads, rather than any node.
    crash_leader: bool,
    /// Every command writes one key.
    one_key: bool,
    /// Chance each node is given a retry (the rest are left out, as by a
    /// client or collector that died part way through).
    retry_reach: u32,
    /// Chance a retry carries another payload under the same retry key.
    new_payload: u32,
    /// Loss of evidence on its way to the frontend.
    frontend_loss: u32,
    /// Chance per step the collector restarts, losing what it counted.
    collector_crash: u32,
    /// Crash a node while it campaigns, when one does.
    crash_candidate: bool,
    /// While healing, lose each voter's first report page to each
    /// campaign, once: a campaign completes only if it asks for a lost
    /// page again (task-d28).
    heal_page_loss: bool,
    /// Loss of a `FastAck` or `SlowAck` to a voter other than its ballot's
    /// leader, while not healing (task-d77). Such a voter learns a commit
    /// from the leader's frontier alone, as every follower does with
    /// acknowledgements to the leader only (task-d74).
    peer_ack_loss: u32,
    /// Chance a command is submitted as answered on the leader's release
    /// alone (task-d100, step A): every voter is told so before it steps
    /// a presentation of it, sends its frontend no evidence for it, and
    /// the collector answers it on a final release from its ballot's
    /// leader naming the admission it was submitted under, or on the
    /// release a leader publishes again for a duplicate, rebuilt from its
    /// record, or from its own node's record as any entry.
    ///
    /// The model applies the collector's rule, not the `Collector`: its
    /// released arm checks neither the release's sender nor its ballot,
    /// so it counts as answered some releases the collector would hold.
    /// Safety is still covered, because the oracle compares every
    /// release, but oracle 6's count of marked commands answered is an
    /// upper bound (#204 review).
    answer_on_release: u32,
    /// Chance (parts per million) a marked command is relayed to its
    /// ballot's leader alone (task-d102, task-d100's step B): presented,
    /// with the relay mark, only at the leader among its hosts -- or at
    /// its first host where none leads, which refuses it as `NotLeading`
    /// -- and then, if no leader took it, presented to every host as a
    /// step-A command, as the collector falls back to fan-out. The leader
    /// proposes it with its payload, and the followers adopt it from the
    /// proposal without pre-accepting it.
    relay: u32,
    /// Chance (parts per million) per step that a leader holding a turn's
    /// fresh proposals sends them, one frame to each follower (task-d102,
    /// the batched round): set, every leader queues its fresh proposals,
    /// and they leave at whatever step the draw cuts them, as `coordd`'s
    /// cut where its loop lowers a group. Off, a proposal leaves as it is
    /// made.
    frames: u32,
    /// A follower's journal completes a run of its queued vote and
    /// adoption batches at once, handed to it as one step of storage
    /// events ([`Follower::step_storage`]), as `coordd`'s node hands it
    /// what a journal group made durable (lever 2, step 1). Off, each
    /// batch completes on its own.
    storage_steps: bool,
    /// An execution's group reaches the journal after its outcome is
    /// taken, in journal order with the protocol batches, as `coordd`'s
    /// does, and the machines count an execution durable only once its
    /// group is (task-d90, point 2). Off, a node flushes its journal
    /// before it executes and an execution is durable when it is taken,
    /// as the models apply.
    late_execution: bool,
    /// Chance a journal completion whose next entry is an execution
    /// group is put off, at the one voter whose journal is slow, which
    /// changes every [`LAG_SPELL`] steps (task-d90): its executions pile
    /// up ahead of their durability, the window a result released before
    /// its group is durable opens, while the others go on deciding.
    execution_lag: u32,
    /// Chance per step that every live voter crashes at once, drawn only
    /// while the domain is at one of the cuts between a decision, the
    /// release of its result and its execution group's durability
    /// (task-d90).
    total_crash: u32,
    /// The negative control of point 2: the machines count an execution
    /// durable when it is taken, so a voter forgets by what it executed
    /// in memory.
    count_in_memory: bool,
    /// Table capacity: the retirement window a voter forgets past.
    capacity: usize,
    /// Chance a follower's batch writing a command's payload row and its
    /// dependency row fails, definitely not committed, when the journal
    /// reaches it (task-d90, point 4). Later batches still complete, so a
    /// later vote's batch can write the dependency row without the payload
    /// row, the state every vote point 4 closed rested on.
    payload_fail: u32,
    /// Whether a failed batch fails every batch queued behind it too, in
    /// order, as `coordd`'s journal does on a definite failure: it drops
    /// the group and its queue, then takes the next batches (#197
    /// review). Without it, only the drawn batch fails and the journal
    /// goes on past it.
    fail_queue: bool,
    /// Whether a voter's store is fenced at each promise, as `coordd`'s
    /// voter fences its journaled store (`JournaledStore::fence`): the
    /// batches still queued under a ballot the promise left behind are
    /// refused, definitely not committed, and every other is kept, the
    /// promise row and what was submitted after it among them. `coordd`'s
    /// voter journals what it queued before it fences (`Voter::fence`);
    /// this doesn't, so it refuses more than `coordd` would, and a batch
    /// of a ballot left behind never lands after the promise here. Nor is
    /// the order `coordd`'s: there the fence comes before the change of
    /// role, so a deposed leader hears its refused batches; here
    /// [`Sim::fence`] runs after the conversion, and the follower the
    /// leader became hears them (#314 review). An execution group
    /// queued behind a refused batch is lost with it, as `coordd` loses a
    /// group whose batch was definitely not journaled, met where it lowers
    /// (`Node::lower_once`) or by its applier (`GroupLost`), and restarts
    /// from its journal: the node is restarted at the next step
    /// ([`Sim::fence`], task-d124). `coordd`'s own fence path loses no
    /// group, since it journals what it queued; the loss is here because
    /// this fence is where the simulator refuses batches. Kept, as
    /// it was, the group went durable over rows the journal never held,
    /// which no `coordd` path does.
    ///
    /// A row run from the environment fences about half its seeds, by a
    /// fixed hash of the seed ([`Fence::BySeed`]), so every sweep job and
    /// CI run reaches both schedules (#313's T2). `PROTOCOL_SIM_FENCE=0`
    /// fences none and `=1` every one.
    fence: Fence,
    /// Chance per step a follower is crashed while a batch writes the
    /// payload row of a command whose dependency row is durable there
    /// without one (task-d90, point 4): restored, the record holds the
    /// dependency row without the payload row.
    payload_crash: u32,
    /// The negative control of point 4: a follower's payload rows never
    /// reach its store, while the follower goes on as if they were
    /// written, as a vote that went out without waiting on its payload
    /// batch, from a voter that then crashed before the batch was
    /// durable.
    drop_payload_rows: bool,
    /// Chance per step the leader is crashed while it has counted a fast
    /// quorum over a proposal of its own whose batch is not durable:
    /// task-d89's window, where its gate commits nothing until the batch
    /// is (task-d90's acceptance).
    gate_crash: u32,
    /// The negative control of the converse of oracle 9: a voter's report
    /// names none of its pre-acceptances' payloads present, rows durable
    /// or not, as a report whose bookkeeping of served payloads drifted.
    hide_preaccepted_payloads: bool,
    /// The leader sends a fresh proposal before its batch is durable, to
    /// the followers that cannot make a fast quorum from it (task-d98).
    early: bool,
    /// Chance a journal completion that falls to the leading node is put
    /// off: its batches complete later than its followers' (task-d98).
    leader_journal_lag: u32,
    /// Chance per step the leader is crashed while it holds a proposal it
    /// sent early whose batch is not durable (task-d98).
    window_crash: u32,
    /// Chance per step the leader is deposed in that window: cut off from
    /// its peers while a follower campaigns, and joined again later
    /// (task-d98).
    window_depose: u32,
    /// The negative control of task-d98's rows: an early proposal reaches
    /// the fast-set followers too, as a copy of the frame, as if the
    /// leader sent it to them early. At three voters one of them then
    /// commits a fast decision over a vote the leader may lose, and the
    /// oracle has to say so.
    early_to_fast_set: bool,
    /// Chance per step the leader is crashed while it serves catch-up
    /// pages to a voter behind it: a page with commands on its way to the
    /// voter, or taken there and not yet executed (task-d106, #213
    /// review). The voter's next donor, once it leads, is open to the
    /// same crash, so a voter that restarted behind loses its donor twice
    /// in a row; the third is spared, so the voter can follow its ballot.
    donor_crash: u32,
    /// Chance the execution of a pulled window, at a voter with a
    /// catch-up page in hand, is put off (row 24): the page stays in hand
    /// while its donor is crashed and a successor elected.
    catch_up_lag: u32,
    /// The most commands a donor's page carries: `MAX_CATCH_UP_COMMANDS`,
    /// or fewer, as a donor whose byte bound cuts its pages (task-d25
    /// review). A row runs 60 to 260 commands, so at a page of 125 no page
    /// leaves the next asked ahead of a window in hand; at a few commands
    /// a page the ask ahead runs under every fault the row has.
    /// `PROTOCOL_SIM_PAGE` sets it in every row.
    page: usize,
    /// Chance (parts per million) that one donor serves a command of its
    /// page with no decided record, as a donor that kept no dependency
    /// row of it would (#302, #303 review). The command and the one donor
    /// that withholds it are drawn by the command's identity and the
    /// seed; every other donor serves its record. The voter served the
    /// entry ends its window before it and asks another donor (seed 73).
    /// The drawn donor withholds only while another voter has executed
    /// the command, so another can serve it: withheld at the one voter
    /// that holds it, the record is lost to every asker, which no donor
    /// of an epoch is in `coordd`, and the voters behind stop there.
    /// No row has a path that drops a donor's row of an executed command
    /// within its epoch, so without this no entry comes with no record.
    /// `PROTOCOL_SIM_FORGET_ROWS` sets it in every row.
    forget_rows: u32,
    /// Whether every donor withholds a drawn command's record, as the
    /// knob did before seed 73's fix (#307 review). A voter behind then
    /// finds no donor to serve it, which `coordd` reaches only below a
    /// restore's boundary, and stops there, which the heal allows
    /// ([`Sim::stopped_at_withheld`]); it is the mode the bare window's failures were found
    /// in, kept so the fixture's lines for them separate a build that
    /// installs such an entry from one that refuses it.
    /// `PROTOCOL_SIM_FORGET_EVERYWHERE=1` sets it.
    forget_everywhere: bool,
    /// Every holder gone for good (task-d119's third option, #185). At
    /// the first campaign given up as `Behind` on a command no voter
    /// executed, or waiting on one (task-d121's build step: a `Behind`
    /// or `HalfInitialized` wait, or a payload a re-proposal waits for),
    /// while no voter leads and every voter that holds that command, in
    /// its table or its durable rows (for a payload wait, its payload),
    /// is down: with `Some(true)` those voters never come back, their
    /// storage destroyed, where they are a minority; with `Some(false)`,
    /// or where they are not a minority, the moment is only marked, the
    /// control. With task-d121's rule on, the heal check holds for the
    /// voters left: they must lead and settle. From the mark the run counts whether any voter led, the
    /// campaigns given up as `Behind` and the boots of the voters left,
    /// and while healing it restarts every live voter [`GONE_BOOTS`]
    /// times more, as an operator's restarts would. `None`: neither.
    holders_gone: Option<bool>,
    /// Once the faults stop, the voter that executed furthest campaigns,
    /// the others promise it, and it is lost for good before it hears one
    /// of them, with as many others as leave a majority (task-d179,
    /// [`Sim::lose_the_voter_ahead`]). The voters left must lead, settle
    /// what was admitted and commit new work, with no restart to clear
    /// what their memory waits for. With task-d121's rule on, since what a
    /// lost voter alone held can otherwise stop them for good.
    lose_ahead: bool,
    /// Campaigns give up as `Behind` at once, without waiting for the
    /// reports they haven't read (before task-d120), as
    /// `PROTOCOL_SIM_NO_REPORT_WAIT` sets for every run.
    no_report_wait: bool,
    /// task-d121's rule: with `Some(true)` every candidate selects with
    /// `SelectionRules::decide_nothing`, as a domain whose genesis names
    /// `decided-nothing` does, and with `Some(false)` none does. `None`
    /// leaves it to `PROTOCOL_SIM_DECIDE_NOTHING=1`, which turns it on
    /// for every run that doesn't set it: a directed control that
    /// compares the two keeps both (Astra on #336).
    decide_nothing: Option<bool>,
}

impl Knobs {
    const BASE: Knobs = Knobs {
        row: 0,
        steps: 2_500,
        commands: 60,
        burst: 1,
        admit: 60_000,
        reach: 1_000_000,
        followers_first: false,
        retry: 0,
        loss: 20_000,
        dup: 20_000,
        hold: 0,
        crash: 1_500,
        restart: 20_000,
        campaign: 2_000,
        crash_leader: false,
        one_key: false,
        retry_reach: 1_000_000,
        new_payload: 0,
        frontend_loss: 0,
        collector_crash: 0,
        crash_candidate: false,
        heal_page_loss: false,
        peer_ack_loss: 0,
        answer_on_release: 0,
        relay: 0,
        frames: 0,
        storage_steps: false,
        late_execution: false,
        execution_lag: 0,
        total_crash: 0,
        count_in_memory: false,
        capacity: CAPACITY,
        payload_fail: 0,
        fail_queue: false,
        fence: Fence::On,
        payload_crash: 0,
        drop_payload_rows: false,
        gate_crash: 0,
        hide_preaccepted_payloads: false,
        early: false,
        leader_journal_lag: 0,
        window_crash: 0,
        window_depose: 0,
        early_to_fast_set: false,
        donor_crash: 0,
        catch_up_lag: 0,
        page: coord_consensus::MAX_CATCH_UP_COMMANDS,
        forget_rows: 0,
        forget_everywhere: false,
        holders_gone: None,
        lose_ahead: false,
        no_report_wait: false,
        decide_nothing: None,
    };

    /// These knobs with task-d98's early proposals and the three faults
    /// that reach them: a leader journal that lags its followers', and
    /// the leader crashed or deposed while a proposal it sent early is
    /// not durable.
    fn with_early(self) -> Knobs {
        Knobs {
            early: true,
            leader_journal_lag: 500_000,
            window_crash: 30_000,
            window_depose: 15_000,
            ..self
        }
    }

    /// The checklist's matrix rows 1 to 5, 9, 10, 12 and 14, rows 16
    /// and 17, and rows 18 to 24.
    fn row(row: u8) -> Knobs {
        let base = Knobs { row, ..Knobs::BASE };
        match row {
            // Fill capacity, fail the leader: bursts past the table, and
            // the leader is the node that crashes.
            1 => Knobs {
                commands: 90,
                burst: 12,
                admit: 20_000,
                crash_leader: true,
                crash: 2_500,
                ..base
            },
            // Different maximum tentative sets: each admission reaches a
            // random subset, messages are lost, the leader fails.
            2 => Knobs {
                reach: 550_000,
                loss: 60_000,
                crash_leader: true,
                ..base
            },
            // Dense conflicts, early missing dependency: one key, and
            // admissions that miss most nodes, so proposals and votes
            // name dependencies whose payloads have not arrived.
            3 => Knobs {
                one_key: true,
                reach: 350_000,
                admit: 90_000,
                ..base
            },
            // Acknowledgement before payload, hold expires, repeat: the
            // followers acknowledge before the leader has the command,
            // and admissions are presented again.
            4 => Knobs {
                followers_first: true,
                retry: 300_000,
                dup: 60_000,
                ..base
            },
            // Delayed old-ballot messages: many held back until a later
            // ballot, and frequent campaigns.
            10 => Knobs {
                hold: 80_000,
                campaign: 6_000,
                crash: 2_500,
                ..base
            },
            // Client or collector dies mid-dissemination: admissions reach
            // a few nodes, the collector restarts and forgets what it
            // counted, and the client presents the command again to a
            // few nodes more (task-d33).
            5 => Knobs {
                reach: 450_000,
                retry: 600_000,
                retry_reach: 400_000,
                collector_crash: 3_000,
                crash: 2_000,
                ..base
            },
            // Repeated interrupted elections: frequent campaigns, a
            // candidate crashed while it campaigns, and history long
            // enough to pass the sweeps, so a budget that grows with
            // ballots or with history shows (task-d33).
            9 => Knobs {
                steps: 9_000,
                commands: 260,
                admit: 80_000,
                campaign: 12_000,
                crash: 3_000,
                restart: 30_000,
                crash_candidate: true,
                heal_page_loss: true,
                ..base
            },
            // Loss beyond the repair-cache window: most evidence to the
            // frontend is lost, so a command settles from the record of
            // its execution or not at all (task-d33).
            12 => Knobs {
                frontend_loss: 700_000,
                loss: 40_000,
                crash: 2_500,
                ..base
            },
            // Lost response, same-identity and new-payload retries: evidence
            // to the frontend lost, commands presented again, some with
            // another payload under the same retry key (task-d33).
            14 => Knobs {
                frontend_loss: 300_000,
                retry: 400_000,
                new_payload: 350_000,
                dup: 40_000,
                ..base
            },
            // Row 9's elections with every acknowledgement to a follower
            // lost, and with half of them (task-d77): a follower that
            // misses a command's commit while a voter that executed it
            // retires it past its window (seeds 362 and 863 here, 550 and
            // 633 in row 17, at three voters).
            16 | 17 => Knobs {
                row,
                peer_ack_loss: if row == 16 { 1_000_000 } else { 500_000 },
                ..Knobs::row(9)
            },
            // The leader's proposal before its batch is durable (task-d98):
            // a leader journal that lags its followers', and the leader
            // crashed or deposed while a proposal it sent early is not
            // durable, more often than rows 1 and 2's early runs do it,
            // with messages lost so a follower may miss the early copy.
            18 => Knobs {
                crash_leader: true,
                crash: 2_000,
                loss: 60_000,
                window_crash: 60_000,
                window_depose: 30_000,
                ..base.with_early()
            },
            // Results released before their execution group is durable
            // (task-d90): execution groups that reach the journal late, and
            // every voter crashed at once at each cut between a decision,
            // the release of its result and its group's durability. Row
            // 1's leader crashes and bursts, so commands are decided and
            // executed in runs that a crash cuts across.
            19 => Knobs {
                row,
                late_execution: true,
                execution_lag: 980_000,
                total_crash: 6_000,
                capacity: 8,
                ..Knobs::row(1)
            },
            // Each vote on a payload row durable at the voter (task-d90,
            // point 4): row 2's admissions that miss most nodes and lost
            // messages, and a follower crashed while it writes the payload
            // row of a record durable without one. Without a failed batch
            // no record is durable without its payload row, so the crash
            // never fires here: row 20 is oracle 9's sweep and its negative
            // control, and row 21 reaches the cut.
            20 => Knobs {
                row,
                reach: 450_000,
                campaign: 6_000,
                payload_crash: 300_000,
                ..Knobs::row(2)
            },
            // Row 20 with a follower's batch of a payload row and its
            // dependency row failed, definitely not committed, so a later
            // vote's batch writes the dependency row alone, and the crash
            // restores such a record (task-d90, point 4). Its seeds found
            // a deposed leader's report of a payload row it never wrote,
            // and a selection that re-proposed a pre-acceptance whose
            // payload no voter held, so its campaign never bound.
            21 => Knobs {
                row,
                payload_fail: 150_000,
                fail_queue: true,
                ..Knobs::row(20)
            },
            // Row 19's late execution with the leader crashed inside
            // task-d89's window: after it counted a fast quorum over its
            // own proposal, and before that proposal's batch is durable.
            // Its gate commits nothing there, so nothing is executed or
            // released over a vote a restarted leader's report would deny.
            // Without the crash of every voter: the leader alone.
            22 => Knobs {
                row,
                total_crash: 0,
                gate_crash: 250_000,
                ..Knobs::row(19)
            },
            // Row 18's early proposals, leader journal lag and window
            // crashes with row 19's late execution and its cuts: both let
            // something leave before it is durable (#197 review, for the
            // batch head).
            23 => Knobs {
                row,
                late_execution: true,
                execution_lag: 980_000,
                total_crash: 6_000,
                capacity: 8,
                ..Knobs::row(18)
            },
            // A voter restarted behind whose donor is crashed while it
            // serves the voter's pages, and the next donor too (task-d106,
            // #213 review): a page lost on its way, and a page taken from
            // a donor that is gone before the voter executes it. Donors
            // come back often enough for a second crash at three voters.
            // A window stopped for a ballot the voter left is counted
            // (`stopped_ballot`), not required: at these sizes a page
            // seldom holds a second window, and the activation test
            // `a_window_stopped_for_a_left_ballot_leaves_the_next_ask_at_the_frontier`
            // drives that shape.
            24 => Knobs {
                donor_crash: 300_000,
                catch_up_lag: 990_000,
                crash: 2_500,
                restart: 40_000,
                ..base
            },
            _ => unreachable!("not a scenario of the simulator: row {row}"),
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum Role {
    Leader(Leader),
    Follower(Follower),
}

/// One entry of a node's journal, in the order it was submitted.
#[derive(Clone, Copy, Debug)]
enum Entry {
    /// A protocol batch.
    Batch(BarrierId),
    /// The execution group of the node's executions through this count
    /// (task-d90's late execution): durable with every entry before it.
    Group(usize),
}

struct Node {
    role: Option<Role>,
    storage: StorageModel,
    /// Entries submitted and not yet complete, in journal order.
    journal: VecDeque<Entry>,
    /// Executed commands, in order, as the node's materializer took them.
    executed: Vec<CommandId>,
    /// How many of `executed` are durable with the application rows: all
    /// of them unless execution groups reach the journal late (task-d90).
    /// A crash loses the rest.
    durable_executed: usize,
    /// Commands whose payload row this node is writing over a durable
    /// dependency row with no durable payload row (task-d90, row 20).
    payload_window: BTreeSet<CommandId>,
    /// The votes that each of its queued batches makes durable, of those it
    /// wrote as a leader.
    votes: BTreeMap<BarrierId, Vec<Vote>>,
    /// Its batches writing a payload row and a dependency row, which row
    /// 20 may fail (task-d90).
    failable: BTreeSet<BarrierId>,
    boot: u8,
    /// Highest ballot this node published `Promise` for.
    promised_out: Option<Ballot>,
    /// Highest durable promise row seen.
    durable_promise: Option<Ballot>,
    /// The ballot each queued batch was submitted under: the one the
    /// node's machine was promised at when it submitted it, as `coordd`'s
    /// store stamps a submission with its voter's ballot (`Knobs::fence`).
    stamps: BTreeMap<BarrierId, Ballot>,
    /// The ballot the store was last fenced at since the node booted.
    fenced: Option<Ballot>,
}

/// The rules every candidate here selects under: one build everywhere,
/// every voter on point 4, as a domain that activated `ReleaseAtExecution`
/// is (task-d90), and task-d121's rule where `knobs` turns it on.
fn rules(knobs: &Knobs) -> coord_consensus::SelectionRules {
    coord_consensus::SelectionRules {
        leave_out_unheld: true,
        decide_nothing: knobs.decide_nothing.unwrap_or_else(decide_nothing_on),
    }
}

/// `PROTOCOL_SIM_DECIDE_NOTHING=1`: task-d121's rule in every run that
/// doesn't set it ([`Knobs::decide_nothing`]).
fn decide_nothing_on() -> bool {
    std::env::var("PROTOCOL_SIM_DECIDE_NOTHING").is_ok_and(|v| v == "1")
}

/// What a node is handed in one step: an event, or a step of storage
/// events ([`Knobs::storage_steps`]).
enum Input {
    Event(Event),
    Storage(Vec<StorageEvent>),
}

impl Node {
    fn alive(&self) -> bool {
        self.role.is_some()
    }

    /// The ballot the node's machine is promised at; `None` while down.
    fn promised(&self) -> Option<Ballot> {
        match self.role.as_ref()? {
            Role::Leader(l) => Some(l.ballots().promised()),
            Role::Follower(f) => Some(f.ballots().promised()),
        }
    }

    /// Count executions durable only as the journal holds their groups
    /// (task-d90), as `coordd`'s node does.
    fn track(&mut self) {
        match self.role.as_mut().expect("alive") {
            Role::Leader(m) => m.track_execution_durability(),
            Role::Follower(m) => m.track_execution_durability(),
        }
    }

    fn step(&mut self, e: Event) -> Vec<Effect> {
        self.step_input(Input::Event(e))
    }

    fn step_input(&mut self, input: Input) -> Vec<Effect> {
        match self.role.as_mut().expect("alive") {
            Role::Leader(m) => match input {
                Input::Event(e) => m.step(e),
                Input::Storage(events) => events
                    .into_iter()
                    .flat_map(|e| m.step(Event::Storage(e)))
                    .collect(),
            },
            Role::Follower(m) => {
                let mut effects = match input {
                    Input::Event(e) => m.step(e),
                    Input::Storage(events) => m.step_storage(events),
                };
                // A campaign waiting on the rows of commands this node
                // executed and forgot is answered by its runtime from its
                // durable rows, as `coordd`'s is (task-d77).
                loop {
                    let wanted = m.executed_rows_wanted();
                    if wanted.is_empty() {
                        break effects;
                    }
                    let rows: BTreeMap<CommandId, CommandRecord> =
                        dependency_rows(&self.storage).into_iter().collect();
                    effects.extend(
                        m.executed_rows(wanted.into_iter().map(|c| (c, rows.get(&c).cloned()))),
                    );
                }
            }
        }
    }
}

struct Msg {
    from: u8,
    to: u8,
    frame: Vec<u8>,
}

/// What the shadow collector holds for one (ballot, command).
#[derive(Default)]
struct Shadow {
    set: Option<VoteSet>,
    admission: Option<Digest32>,
    /// Leader replies waiting for an admission to count them under.
    leader: Vec<FastAck>,
}

impl Shadow {
    /// Count what node `from` sent, if it is evidence for `command` in `b`,
    /// submitted under `submitted`.
    fn count(
        &mut self,
        n: u8,
        from: u8,
        (b, command): (Ballot, CommandId),
        submitted: Option<Digest32>,
        message: ProtocolMessage,
    ) -> &VoteSet {
        let set = self
            .set
            .get_or_insert_with(|| VoteSet::new(quorum(b, n), command));
        // A leader reply is compact: the collector counts it under the
        // admission its entry was submitted under, never under whatever
        // acknowledgement came first.
        if self.admission.is_none() {
            self.admission = submitted;
        }
        match message {
            ProtocolMessage::FastAck(a) => {
                let _ = set.add(Vote::Fast(a));
            }
            ProtocolMessage::SlowAck(a) => {
                let _ = set.add(Vote::Slow(a));
            }
            ProtocolMessage::LeaderReply {
                ballot: b,
                command,
                seqnum,
                deps,
                path,
            } => self.leader.push(FastAck {
                replica: r(from),
                ballot: b,
                command,
                deps,
                paths: Vec::new(),
                path,
                admission: Digest32([0; 32]),
                seqnum: Some(seqnum),
            }),
            _ => {}
        }
        if let Some(admission) = self.admission {
            for mut reply in core::mem::take(&mut self.leader) {
                reply.admission = admission;
                let _ = set.add(Vote::Fast(reply));
            }
        }
        set
    }
}

/// What the votes of `set` decided: on the fast path, on the slow one, or on
/// both.
#[cfg(debug_assertions)]
fn decisions(set: &VoteSet, n: u8) -> Vec<Decision> {
    let (Some(proposal), Some(facts)) = (set.proposal(), set.admission()) else {
        return Vec::new();
    };
    let decision = |voted: BTreeSet<ReplicaId>, path| Decision {
        command: proposal.command,
        deps: proposal.deps.clone(),
        facts,
        ballot: proposal.ballot,
        voted,
        path,
    };
    let mut decisions = Vec::new();
    if matches!(set.learned(), Some(Learned::Fast { .. })) {
        let fast_set = quorum(proposal.ballot, n).fast_set().clone();
        decisions.push(decision(fast_set, Some(proposal.path)));
    }
    if set.learned_slow().is_some() {
        let adopted = set.voted().into_iter().filter(|v| set.adopted_by(v));
        decisions.push(decision(adopted.collect(), None));
    }
    decisions
}

/// The votes that a batch of the leader of `b` makes durable: each proposal in
/// it, and each acceptance, which is what the leader's own adoption rests on
/// (task-d19): in the proposal's batch or, where the command waits for one
/// before it, in a later one. It tells nobody of them where a command is
/// answered on its release alone (task-d100) or is proposed again at a
/// takeover.
fn votes_in(b: Ballot, batch: &coord_core::effect::PersistBatch) -> Vec<Vote> {
    let rows = |tag: u8| {
        batch
            .updates
            .iter()
            .filter_map(move |u| Some((row_of(u.collection.0, &u.key, tag)?, u.value.as_ref()?)))
    };
    let records: BTreeMap<CommandId, CommandRecord> = rows(DEPENDENCY_TAG)
        .map(|(c, row)| (c, decode_dependency(row).unwrap()))
        .collect();
    let mut votes = Vec::new();
    for (command, row) in rows(PROPOSAL_TAG) {
        let proposal = decode_proposal(row).unwrap();
        assert_eq!(proposal.ballot, b);
        votes.push(Vote::Fast(FastAck {
            replica: b.leader,
            ballot: b,
            command,
            deps: proposal.deps,
            paths: Vec::new(),
            path: proposal.path,
            admission: records[&command].payload.expect("a proposal has its facts"),
            seqnum: Some(proposal.seqnum),
        }));
    }
    for (command, record) in records {
        if let (true, Some(admission)) = (record.phase >= Phase::Accept, record.payload) {
            votes.push(Vote::Slow(SlowAck {
                replica: b.leader,
                ballot: b,
                command,
                admission,
            }));
        }
    }
    votes
}

/// Whether all that a selection has fits in one order: each command after all
/// that it depends on, and one of those directly before it. What the candidate
/// executed comes first, `ran`, each with what it was decided after: an entry of
/// such a command is the same one. A command proposed again may go anywhere
/// after. What the candidate took from a peer and has yet to execute
/// needs no word of its own: its report has that at COMMIT, so the selection
/// carries it.
/// The whole-system proof takes this from the order check (`in_line` in
/// `src/system/model.rs`).
fn in_one_order(d: &SyncDecision, ran: &[(CommandId, &BTreeSet<CommandId>)]) -> bool {
    let mut placed: BTreeSet<CommandId> = BTreeSet::new();
    let mut last = None;
    for (c, deps) in ran {
        let entry = d.entries.get(c);
        let same = entry.is_none_or(|e| e.deps.iter().copied().collect::<BTreeSet<_>>() == **deps);
        let follows = last.is_none_or(|last| deps.contains(&last));
        if !same || !follows || !deps.is_subset(&placed) || !placed.insert(*c) {
            return false;
        }
        last = Some(*c);
    }
    let entries: Vec<&SyncEntry> = d.entries.values().collect();
    let left: BTreeSet<usize> = (0..entries.len())
        .filter(|e| !placed.contains(&entries[*e].command))
        .collect();
    goes_on(d, &entries, left, last, placed)
}

/// Whether the entries `left` can go on from `last`, where the commands
/// `placed` are before.
fn goes_on(
    d: &SyncDecision,
    entries: &[&SyncEntry],
    mut left: BTreeSet<usize>,
    mut last: Option<CommandId>,
    mut placed: BTreeSet<CommandId>,
) -> bool {
    loop {
        // The entries that nothing left has to come before, by whether a
        // command proposed again has to.
        let (mut at_once, mut after_gap) = (Vec::new(), Vec::new());
        for e in &left {
            let on = &entries[*e].deps;
            let missing: Vec<CommandId> =
                on.iter().filter(|c| !placed.contains(c)).copied().collect();
            if missing.is_empty() {
                at_once.push(*e);
            } else if missing.iter().all(|c| d.reproposed.contains(c)) {
                after_gap.push((*e, missing));
            }
        }
        // One that waits for nothing else has to be next.
        if let Some(e) = at_once.first() {
            let entry = entries[*e];
            let follows = match last {
                Some(last) => entry.deps.contains(&last),
                None => true,
            };
            if at_once.len() > 1 || !follows {
                return false;
            }
            left.remove(e);
            last = Some(entry.command);
            placed.insert(entry.command);
            continue;
        }
        return left.is_empty()
            || after_gap.into_iter().any(|(e, missing)| {
                let mut left = left.clone();
                left.remove(&e);
                let mut placed = placed.clone();
                placed.extend(missing);
                let command = entries[e].command;
                placed.insert(command);
                goes_on(d, entries, left, Some(command), placed)
            });
    }
}

/// A command's pending second presentation.
struct Retry {
    at_step: u32,
    seq: u64,
    key: u8,
    /// 0 for the payload first presented, 1 for another under its key.
    variant: u8,
    nodes: Vec<u8>,
}

/// What a command was presented as, to present it again.
#[derive(Clone, Copy)]
struct Offer {
    seq: u64,
    key: u8,
    variant: u8,
    /// The node whose frontend took the caller's request: its collector
    /// holds the entry and answers it from that node's own durable
    /// record once the entry is one only the record answers.
    host: u8,
}

/// Commands a key may be the latest of: the most tombstones a table keeps
/// beyond its capacity (design Section 13.1).
const KEYS: usize = 4;

/// Rounds the domain has, once the faults stop, to settle what it
/// admitted (oracle 6). In a round every message in flight is delivered,
/// every journal completes, and every node executes what it can.
const HEAL_BUDGET: u32 = 400;

/// The rounds at the end of a heal in which a voter
/// [`Knobs::forget_everywhere`] stops must have executed nothing
/// (`Sim::stopped_at_withheld`): a quarter of the budget.
const HEAL_STALL: u32 = HEAL_BUDGET / 4;

/// The restarts of every live voter while healing after
/// `Knobs::holders_gone`'s mark, past the one healing starts with.
const GONE_BOOTS: u32 = 3;
/// Rounds between the frontend's offers of what has not settled.
const OFFER_EVERY: u32 = 8;
/// Rounds between the runtime's timers while healing.
const TIMER_EVERY: u32 = 2;
/// Rounds a voter without a leader waits before it campaigns, while
/// healing (`coordd`'s election patience).
const PATIENCE: u32 = 6;
/// Rounds a promise, or a campaign of its own, is given to synchronize,
/// and the longest wait between campaigns (the election's ceiling).
const CEILING: u32 = 48;
/// Timer passes a campaign about to give up as `Behind` waits for the
/// reports it hasn't read (task-d120): the patience, as `coordd` waits
/// its base election timeout, counted in the passes that ask again.
const REPORT_WAIT_TIMERS: u32 = PATIENCE / TIMER_EVERY;

/// Whether campaigns wait for the reports they haven't read before
/// giving up as `Behind` (task-d120): on unless
/// `PROTOCOL_SIM_NO_REPORT_WAIT` is set, for the count before the wait.
fn report_wait_on() -> bool {
    std::env::var_os("PROTOCOL_SIM_NO_REPORT_WAIT").is_none()
}
/// Steps one voter's journal is the slow one, with an execution lag.
const LAG_SPELL: u32 = 300;

struct Sim {
    n: u8,
    knobs: Knobs,
    seed: u64,
    rng: NamedStreams,
    nodes: Vec<Node>,
    net: Vec<Msg>,
    /// Messages held back until the next campaign.
    held: Vec<Msg>,
    admitted: u64,
    retries: Vec<Retry>,
    /// Admissions presented to followers and still owed to the leader.
    owed_to_leader: Vec<(u32, u64, u8)>,
    highest_ballot: u64,
    shadow: BTreeMap<(u64, ReplicaId, CommandId), Shadow>,
    /// The votes that the voters cast, whoever was told of them and whether or
    /// not it arrived, by the facts that they are for: a vote under other facts
    /// must not keep the rest from counting.
    votes_cast: BTreeMap<(u64, ReplicaId, CommandId, Digest32), VoteSet>,
    /// What each ballot's Sync named, which its leader proposes again.
    named: BTreeSet<(u64, CommandId)>,
    /// Each node's last selection that was held to the premises: its ballot,
    /// and which of its campaign's selections it was.
    #[cfg(debug_assertions)]
    premises_checked: Vec<Option<(Ballot, u64)>>,
    /// Whether a follower's timer asks for the leader's executed history
    /// (task-d08's pacer). On unless `PROTOCOL_SIM_NO_CATCH_UP` is set.
    /// It was off while it reached the fast-path gap that #116's leader
    /// adoption and #118's path-log alignment (F7) closed.
    catch_up: bool,
    /// The admission each command was submitted under, as the collector
    /// stores it beside its entry: what a leader reply is counted under.
    submitted: BTreeMap<CommandId, Digest32>,
    /// The one dependency set of each decided command, and who said so.
    decided: BTreeMap<CommandId, (BTreeSet<CommandId>, String)>,
    /// Commands some voter counted a quorum over: a leader's commits from
    /// its votes, and a follower's commit as an acknowledgement reaches it
    /// (the converse of oracle 9, task-d90).
    counted: BTreeSet<CommandId>,
    /// The one execution order.
    order: Vec<CommandId>,
    step: u32,
    /// Counters for the report.
    stats: Stats,
    /// Recent actions, kept when `PROTOCOL_SIM_TRACE` is set.
    trace: Option<VecDeque<String>>,
    /// The model's view of each transition (task-d135), written when
    /// `PROTOCOL_SIM_MODEL_TRACE` names a file.
    model_trace: Option<ModelTrace>,
    /// Every command admitted, as it was presented (oracle 6).
    offers: BTreeMap<CommandId, Offer>,
    /// Commands the frontend learned from evidence.
    learned: BTreeSet<CommandId>,
    /// Commands submitted as answered on the release alone (task-d100,
    /// step A), and those the collector answered on a release.
    marked: BTreeSet<CommandId>,
    answered: BTreeSet<CommandId>,
    /// Commands a voter refused for another bound under their retry key.
    refused_for: BTreeMap<CommandId, CommandId>,
    /// Commands a voter told the frontend it keeps no payload of any
    /// more (`Refused { Forgotten }`): the collector answers them from
    /// the durable record of their execution.
    forgotten: BTreeSet<CommandId>,
    /// Commands the collector presented again after the faults stopped.
    reoffered: BTreeSet<CommandId>,
    /// Commands executed anywhere: each has a record that answers it.
    executed_anywhere: BTreeSet<CommandId>,
    /// How each command executed anywhere was executed: as a nothing
    /// (task-d121), or with its payload.
    executed_as_nothing: BTreeMap<CommandId, bool>,
    /// The facts that each command was executed under, the same everywhere.
    executed_under: BTreeMap<CommandId, Digest32>,
    /// Each command decided anywhere, as a nothing or with its payload,
    /// and where that was first seen (task-d121): executed, counted by a
    /// leader, committed at a follower's acknowledgement, or learned at
    /// the frontend. A voter destroyed later keeps what it decided here.
    decided_as: BTreeMap<CommandId, (bool, String)>,
    /// Commands a submitter was answered as refused, decided as nothing
    /// (task-d121, #315 review), and how.
    refused_as_nothing: BTreeMap<CommandId, String>,
    /// Each node's current follower machine's count of selections
    /// task-d121's condition 5 kept the rule off, as last read.
    kept_by_drop_seen: Vec<u64>,
    /// The command each node's current follower machine gave its
    /// campaign up as `Behind` on, once counted: a machine that gave up
    /// refuses every later campaign of its boot on the same command.
    behind_counted: Vec<Option<CommandId>>,
    /// Each node's current follower machine's count of campaigns given
    /// up as `Behind` whose selection dropped a candidate behind an
    /// unreported dependency it doesn't hold decided, as last read.
    behind_undecided_seen: Vec<u64>,
    /// Each node's current follower machine's count of waits for the
    /// reports it hadn't read (task-d120), as last read.
    report_waits_seen: Vec<u64>,
    /// The same for its selections refused on a COMMIT entry's
    /// dependency they only re-propose (task-d125).
    commit_dependency_refusals_seen: Vec<u64>,
    /// The same for the Syncs it held behind an execution (task-d147).
    held_for_execution_seen: Vec<u64>,
    /// The ballot of the campaign each node's follower waits on the
    /// unread reports for, and the timer passes seen since it began.
    report_wait_timers: Vec<Option<(Ballot, u32)>>,
    /// The commands campaigns were given up as `Behind` on, counted in
    /// this check and not yet read by `Knobs::holders_gone`, and whether
    /// each one's selection counted such a drop.
    gave_up: Vec<(CommandId, bool)>,
    /// The voters `Knobs::holders_gone` destroyed: they never restart.
    destroyed: BTreeSet<u8>,
    /// The command `Knobs::holders_gone` marked its moment on.
    gone_mark: Option<CommandId>,
    /// Faults have stopped.
    healing: bool,
    /// Entries and edges of the Syncs each node's current machine was
    /// given to install (oracle 5).
    sync_work: Vec<u64>,
    /// The most entries of any one Sync each node was given, its own
    /// selection included: how far recovery work may take its table past
    /// the capacity.
    sync_entries: Vec<usize>,
    /// The most commands of any one catch-up page each node was given:
    /// pulled commands enter a full table too (task-d24).
    pulled_entries: Vec<usize>,
    /// When each node last restarted, and when it last began a campaign.
    booted_at: Vec<u32>,
    campaign_at: Vec<u32>,
    /// Each voter's election, as `coordd` keeps one (task-d01, task-d10):
    /// since when it has had no leader, its wait before the next campaign,
    /// and the promised ballot not yet synchronized with since when.
    leaderless_since: Vec<Option<u32>>,
    backoff: Vec<u32>,
    unsynced: Vec<Option<(Ballot, u32)>>,
    /// The first round after the faults stopped.
    heal_start: u32,
    /// The counters as the faults stopped, before healing restarts every
    /// node: what a model trace shows its row's faults by (task-d135).
    faults: Stats,
    /// Report pages lost while healing: (from, to, ballot number, page).
    pages_lost: BTreeSet<(u8, u8, u64, u32)>,
    /// The ballot of each node's campaign selection last counted as Sync
    /// work, and the size counted: a candidate installs its own selection
    /// as a Sync.
    selection_counted: Vec<Option<(Ballot, u64)>>,
    /// Each node's catch-up pacer, as `coordd` keeps one (task-d08):
    /// whether the probe it makes after it starts is done, and the frontier at its last
    /// ask with the asks gone unanswered since.
    probed: Vec<bool>,
    /// The catch-up pages a node had taken when its probe first asked:
    /// a different count later is a page that answered it (#98).
    probe_pages: Vec<Option<u64>>,
    asked_at: Vec<Option<usize>>,
    unanswered: Vec<usize>,
    /// The node whose page with commands each voter last took, and the
    /// donors crashed serving it since it last caught up (row 24).
    donor_of: Vec<Option<u8>>,
    /// Nodes a fence left with an execution group lost, restarted at the
    /// top of the next step (task-d124).
    restart_owed: BTreeSet<u8>,
    donors_lost: Vec<u32>,
    /// Oracle 7 (task-d90): the result each command was first released
    /// with, as the bytes of its response, taken when a voter executed it
    /// in memory: what the release rule may hand a caller before the
    /// execution group is durable.
    released: BTreeMap<CommandId, Vec<u8>>,
    /// The voter whose journal is slow (task-d90's execution lag).
    lagging: Option<u8>,
    /// Commands seen in task-d89's window at a leader.
    gate_seen: BTreeSet<CommandId>,
    /// Report pages oracle 9 read, by node, boot, ballot number and page:
    /// a page asked for again is served as first sent (task-d28), and is
    /// read at the cut it was taken at.
    pages_read: BTreeSet<(u8, u8, u64, u32)>,
    /// Whether each node, leading, holds a proposal it sent early whose
    /// batch is not durable yet (task-d98): set when the copy leaves,
    /// cleared when its journal has nothing left in flight.
    window: Vec<bool>,
    /// A node cut off from its peers, and the step it is joined again
    /// (task-d98's deposition).
    partition: Option<(u8, u32)>,
}

#[derive(Default, Debug, Clone, Copy)]
struct Stats {
    executed: usize,
    learned: usize,
    /// Commands answered on a release alone (task-d100, step A), and the
    /// releases a leader published again for a duplicate.
    answered_on_release: usize,
    released_again: usize,
    /// Commands presented relayed at a leader (task-d102), relayed ones
    /// a voter that isn't leading refused and that fell back to fan-out,
    /// and proposals sent with their payload.
    relayed: usize,
    relay_fallbacks: usize,
    relayed_proposals: usize,
    /// Proposal frames sent (task-d102), and the proposals they carried.
    frames: usize,
    framed: usize,
    campaigns: u32,
    crashes: u32,
    /// Crashes of a node that was leading its ballot.
    leader_crashes: u32,
    /// Catch-up pages answered, and commands executed from them.
    catch_up_pages: u32,
    caught_up: u64,
    ballots: u64,
    /// Steps healing took (the largest, in a total), and whether it
    /// healed.
    heal_steps: u32,
    healed: bool,
    /// Commands settled as refused for another under their key.
    conflicts: usize,
    /// Peaks of oracle 5, over every node.
    peak_records: usize,
    peak_ledger: usize,
    peak_bindings: usize,
    peak_held: usize,
    /// Largest ratio of Sync examinations to the Sync work given, in
    /// hundredths.
    peak_examinations_pct: u64,
    /// What the run decided, folded into one number: every node's
    /// execution order and every learned command's dependencies
    /// (task-d46). A change that must not move a decision -- a data
    /// structure under the machines -- leaves it as it was, seed for
    /// seed.
    decisions: u64,
    /// Results released, and executions compared with a released result
    /// (oracle 7, task-d90).
    released: usize,
    compared: usize,
    /// Executions a crash took back before their group was durable, and
    /// the most one voter held ahead of its durable groups.
    executions_lost: usize,
    peak_undurable: usize,
    /// Crashes of every voter at once (task-d90), and the cuts each was
    /// at: a command learned and executed nowhere; a result released
    /// with its group durable nowhere; and an execution durable at one
    /// voter and not at another.
    total_crashes: u32,
    /// Votes checked against a durable payload row (oracle 9), followers
    /// crashed while writing a payload row over a durable dependency row,
    /// and records restored with a dependency row and no payload row
    /// (task-d90, point 4).
    votes_checked: usize,
    payload_failures: u32,
    /// Batches failed behind a failed one (`Knobs::fail_queue`).
    queue_failures: u32,
    /// Restarts of the collector (row 5), and evidence to the front end
    /// and acknowledgements to a follower the network dropped (rows 12,
    /// 14, 16 and 17): a model trace's faults (task-d135).
    collector_restarts: u32,
    frontend_losses: u32,
    peer_ack_losses: u32,
    /// Commands two of whose batches failed in order in one queue
    /// failure, as a vote batch and then the adoption batch behind it
    /// (#197 review).
    queue_orders: u32,
    /// Batches a fence at a promise refused (`Knobs::fence`).
    fenced: u32,
    /// Restarts at a fence that refused a batch with an execution group
    /// queued behind it (task-d124).
    fence_restarts: u32,
    /// Commands executed as nothing (task-d121), each counted once.
    nothing_executed: u32,
    /// Commands a selection that led decided as nothing (task-d121),
    /// once for each such selection. A nothing a later selection replaces
    /// with the command's payload counts here and not in
    /// `nothing_executed`. Both kinds: a re-proposal the selection
    /// proposes as nothing and an adopted entry it marks (Astra on #337).
    /// Only what the selection itself decided (`Campaign::decided_nothing`):
    /// a nothing an earlier ballot decided counts in `nothing_carried`.
    nothing_selected: u32,
    /// Of those, the adopted entries it marked: their payloads are what no
    /// report holds (the payload shape). The others no report holds at all.
    nothing_marked: u32,
    /// Nothings a selection that led carried from an earlier ballot, as
    /// marked entries, without deciding them itself.
    nothing_carried: u32,
    /// Voters a heal left stopped at a record every donor withholds
    /// (`Knobs::forget_everywhere`, `Sim::stopped_at_withheld`).
    withheld_stops: u32,
    /// Voters that promised the voter [`Knobs::lose_ahead`] lost, and had
    /// executed less.
    left_behind_a_lost_voter: u32,
    /// After a run with a mark healed (`Knobs::holders_gone`): the rounds
    /// a command submitted then took to commit at every voter left. The
    /// run fails if it never does.
    probe_rounds: Option<u32>,
    /// Whether the command `Knobs::holders_gone` marked was executed as
    /// nothing (task-d121).
    gone_on_nothing: bool,
    /// Selections task-d121's condition 5 kept the rule off: a drop
    /// behind a command no report holds was counted.
    nothing_kept_by_drop: u64,
    payload_windows: u32,
    payload_crashes: u32,
    restored_without_payload: usize,
    cut_decided: u32,
    cut_released: u32,
    cut_durable: u32,
    /// Commands the leader counted a fast quorum over before its proposal
    /// batch was durable, and leader crashes while one was (task-d89's
    /// window).
    gate_windows: usize,
    gate_crashes: u32,
    /// Pre-acceptances a selection left out for want of a payload row at
    /// any reporter, each checked never to have been decided.
    left_out: usize,
    /// How the reports of a selection remembered each decision made before
    /// it: executed, committed, shown, left out.
    remembered: [usize; 4],
    /// Those of a command answered on its release alone, of which no vote
    /// goes to the frontend.
    remembered_marked: usize,
    /// Of those, the ones that take the leader's own adoption.
    remembered_by_leader: usize,
    /// Decisions, of commands that are not answered so, that a leader's
    /// proposal of what its Sync named was the first to make.
    remembered_again: usize,
    /// Selections that replaced one that was checked already, and those of
    /// them made as the wait for the unread reports ended.
    replaced: usize,
    replaced_at_timer: usize,
    /// Selections whose order check was held to its premises, and those of
    /// them with too many candidates to try every set of.
    orders_checked: usize,
    /// Selections that fit in one order, and those of them with an entry
    /// after a command proposed again.
    in_one_order: usize,
    across_a_gap: usize,
    orders_too_wide: usize,
    /// Of those, the ones that were decided and pass only because a voter
    /// had executed them durably: they rest on catch-up and task-d77, not
    /// on the payload argument (#197 review).
    left_out_executed: usize,
    /// Proposal copies that left before their batch was durable
    /// (task-d98).
    early_sends: u64,
    /// Leaders crashed, and leaders deposed, while a proposal they sent
    /// early was not durable (task-d98).
    window_crashes: u32,
    window_deposes: u32,
    /// Leaders crashed while serving catch-up pages to a voter behind
    /// them (row 24); of those, the ones with a page the voter had taken
    /// and not installed, and the ones whose voter had lost a donor the
    /// same way since it last caught up.
    donor_crashes: u32,
    donor_crashes_taken: u32,
    donor_crashes_again: u32,
    /// Windows voters stopped for a ballot they had left, and pages
    /// stopped as stale (task-d106 step 0's counts), summed over every
    /// follower machine of the run.
    stopped_ballot: u64,
    stopped_stale: u64,
    /// Pages asked ahead of a window in hand, and taken behind it
    /// (task-d25), likewise.
    asked_ahead: u64,
    taken_ahead: u64,
    /// Entries donors served with no decided record (`Knobs::forget_rows`),
    /// and the windows voters stopped at one, summed over every follower
    /// machine of the run.
    undecided_served: u64,
    stopped_undecided: u64,
    /// Entries donors served for commands executed as nothing
    /// (task-d121): a catch-up past a nothing.
    nothing_served: u64,
    /// Learning passes a step of storage events passed over, at every
    /// follower (lever 2, step 1).
    storage_passes_skipped: u64,
    /// Of those, the ones passed over while a follower campaigned, and at
    /// a catch-up window's batch (#269 review).
    storage_passes_skipped_campaigning: u64,
    storage_passes_skipped_window: u64,
    /// Campaigns given up as `Behind` (task-d05), and of those the ones
    /// on a command no voter had executed when it gave up: what the
    /// selection names and no report carries, which no catch-up brings
    /// either, so nobody leads until a voter that holds it does
    /// (task-d119).
    behind: u32,
    behind_unexecuted: u32,
    /// Of those, the ones whose selection dropped a possible-fast
    /// candidate behind a command no report holds and the candidate
    /// doesn't hold decided: where task-d121's condition 5 keeps its rule
    /// off (its C0 measurement).
    behind_undecided: u32,
    behind_unexecuted_undecided: u32,
    /// Campaigns that waited for the reports they hadn't read before
    /// giving up as `Behind` (task-d120), each counted once.
    report_waits: u32,
    /// Selections refused as `Behind` on a COMMIT entry's dependency they
    /// only re-propose (task-d125): each refusal, waits included.
    commit_dependency_refusals: u32,
    /// Syncs a follower held until it executed a dependency of a COMMIT
    /// entry the Sync leaves out (task-d147, the installer-side rule).
    held_for_execution: u64,
    /// Campaigns a follower rejected as `HalfInitialized`: an entry at
    /// ACCEPT whose payload no reporter holds (task-d121's payload shape).
    /// Only the rejections are counted. A selection that fails so while its
    /// campaign sets a report aside or waits for more
    /// (`Campaign::try_select_decided`) is not, and neither is whether it
    /// dropped a candidate behind an undecided command: `select_counted`
    /// returns before `possible_fast_decisions` runs, so task-d121's C0
    /// read those with a scratch probe.
    half_initialized: u32,
    /// Possible-fast candidates selections dropped whose dependencies
    /// reach a command no report holds and the candidate doesn't hold
    /// decided, every selection made counted, summed over every follower
    /// machine; and whether the run had any (task-d119's note).
    unreported_drops: u64,
    unreported_drop_runs: u32,
    /// Selections bound that dropped a possible-fast candidate whose
    /// dependencies reach a command no report holds, where the candidate
    /// holds every such command decided (task-d119). Where it doesn't,
    /// the run fails.
    bound_unreported: u64,
    bound_unreported_undecided: u64,
    /// Commands a selection re-proposed, or carried under other
    /// dependencies, that an earlier selection decided, where the oracle
    /// at selection time did not fail the run: a quorum of the selection's
    /// configuration already held durable promise rows for a later ballot
    /// of its epoch, so nothing it proposes can be accepted by a quorum
    /// (`Sim::superseded`, seeds 20/5/755 and 20/3/704 on #312). A
    /// command it decided anyway is still caught where it is learned or
    /// executed.
    superseded_binds: u64,
    /// Campaigns given up unbound on hearing from the leader of a later
    /// ballot of their epoch (`FollowerRejection::CampaignSuperseded`,
    /// #390): what kept seeds 20/5/755, 20/3/704 and 19/5/928 binding a
    /// superseded selection.
    superseded_campaigns: u32,
    /// `Knobs::holders_gone`: the command its mark is on, the voters it
    /// destroyed (a mask), whether any voter led from the mark on, the
    /// campaigns given up as `Behind` from it and of those the ones on
    /// the marked command, and the boots of the voters left from it.
    gone_on: Option<CommandId>,
    gone: u8,
    led_after_gone: bool,
    behind_after_gone: u32,
    behind_after_gone_on_it: u32,
    boots_after_gone: u32,
    /// Of the campaigns given up as `Behind` from the mark, the ones
    /// whose selection counted a drop as `behind_undecided` does: a stall
    /// where every one did is one task-d121's condition 5 keeps.
    behind_after_gone_undecided: u32,
}

/// FNV-1a over `bytes`, continuing from `hash`.
fn fold(hash: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(hash, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

impl Sim {
    fn new(n: u8, mut knobs: Knobs, seed: u64) -> Self {
        // The run's fence, decided once: a trace and a failure say it.
        knobs.fence = knobs.fence.on(seed).into();
        let mut master = [0u8; 32];
        master[..8].copy_from_slice(&seed.to_be_bytes());
        master[8] = n;
        master[9] = knobs.row;
        let mut nodes = Vec::new();
        for me in 0..n {
            let role = if me == 0 {
                let mut leader = Leader::new(
                    LeaderConfig {
                        identity: identity(0, n),
                        quorum: quorum(ballot(0, 0), n),
                        genesis: ballot(0, 0),
                        frontend: FRONTEND,
                        capacity: knobs.capacity,
                    },
                    None,
                    ExecutionPosition::ZERO,
                );
                leader.set_learning(LearningMode::Full);
                leader.observe_learning();
                leader.set_early_proposal(knobs.early);
                leader.set_batch_frames(knobs.frames > 0);
                Role::Leader(leader)
            } else {
                let mut follower = Follower::new(FollowerConfig {
                    identity: identity(me, n),
                    quorum: quorum(ballot(0, 0), n),
                    genesis: ballot(0, 0),
                    frontend: FRONTEND,
                    capacity: knobs.capacity,
                });
                follower.set_learning(LearningMode::Full);
                follower.set_selection_rules(rules(&knobs));
                follower.set_report_wait(report_wait_on() && !knobs.no_report_wait);
                Role::Follower(follower)
            };
            nodes.push(Node {
                role: Some(role),
                storage: StorageModel::default(),
                journal: VecDeque::new(),
                executed: Vec::new(),
                durable_executed: 0,
                payload_window: BTreeSet::new(),
                failable: BTreeSet::new(),
                boot: 1,
                promised_out: None,
                durable_promise: None,
                stamps: BTreeMap::new(),
                votes: BTreeMap::new(),
                fenced: None,
            });
        }
        let mut sim = Sim {
            n,
            knobs,
            seed,
            rng: NamedStreams::new(master),
            nodes,
            net: Vec::new(),
            held: Vec::new(),
            admitted: 0,
            retries: Vec::new(),
            owed_to_leader: Vec::new(),
            highest_ballot: 0,
            shadow: BTreeMap::new(),
            votes_cast: BTreeMap::new(),
            named: BTreeSet::new(),
            #[cfg(debug_assertions)]
            premises_checked: vec![None; usize::from(n)],
            submitted: BTreeMap::new(),
            catch_up: std::env::var_os("PROTOCOL_SIM_NO_CATCH_UP").is_none(),
            decided: BTreeMap::new(),
            counted: BTreeSet::new(),
            order: Vec::new(),
            step: 0,
            stats: Stats::default(),
            trace: std::env::var_os("PROTOCOL_SIM_TRACE").map(|_| VecDeque::new()),
            model_trace: ModelTrace::from_env(n, &knobs, seed),
            offers: BTreeMap::new(),
            learned: BTreeSet::new(),
            marked: BTreeSet::new(),
            answered: BTreeSet::new(),
            refused_for: BTreeMap::new(),
            forgotten: BTreeSet::new(),
            reoffered: BTreeSet::new(),
            executed_anywhere: BTreeSet::new(),
            executed_as_nothing: BTreeMap::new(),
            executed_under: BTreeMap::new(),
            decided_as: BTreeMap::new(),
            refused_as_nothing: BTreeMap::new(),
            kept_by_drop_seen: vec![0; usize::from(n)],
            behind_counted: vec![None; usize::from(n)],
            behind_undecided_seen: vec![0; usize::from(n)],
            report_waits_seen: vec![0; usize::from(n)],
            commit_dependency_refusals_seen: vec![0; usize::from(n)],
            held_for_execution_seen: vec![0; usize::from(n)],
            report_wait_timers: vec![None; usize::from(n)],
            gave_up: Vec::new(),
            destroyed: BTreeSet::new(),
            gone_mark: None,
            healing: false,
            sync_work: vec![0; usize::from(n)],
            sync_entries: vec![0; usize::from(n)],
            pulled_entries: vec![0; usize::from(n)],
            booted_at: vec![0; usize::from(n)],
            campaign_at: vec![0; usize::from(n)],
            leaderless_since: vec![None; usize::from(n)],
            backoff: vec![PATIENCE; usize::from(n)],
            unsynced: vec![None; usize::from(n)],
            heal_start: 0,
            faults: Stats::default(),
            pages_lost: BTreeSet::new(),
            selection_counted: vec![None; usize::from(n)],
            probed: vec![false; usize::from(n)],
            probe_pages: vec![None; usize::from(n)],
            asked_at: vec![None; usize::from(n)],
            unanswered: vec![0; usize::from(n)],
            donor_of: vec![None; usize::from(n)],
            donors_lost: vec![0; usize::from(n)],
            restart_owed: BTreeSet::new(),
            released: BTreeMap::new(),
            lagging: None,
            gate_seen: BTreeSet::new(),
            pages_read: BTreeSet::new(),
            window: vec![false; usize::from(n)],
            partition: None,
        };
        for i in 0..n {
            if sim.tracks() {
                sim.nodes[usize::from(i)].track();
            }
            let effects = sim.nodes[usize::from(i)].step(boot_event(1));
            sim.handle(i, effects);
        }
        sim
    }

    /// Whether the machines count executions durable as their groups
    /// reach the journal (task-d90): with late execution, unless the
    /// negative control counts them in memory.
    fn tracks(&self) -> bool {
        self.knobs.late_execution && !self.knobs.count_in_memory
    }

    fn note(&mut self, what: impl FnOnce() -> String) {
        if let Some(t) = self.trace.as_mut() {
            if t.len() >= trace_lines() {
                t.pop_front();
            }
            t.push_back(format!("{:>5} {}", self.step, what()));
        }
    }

    /// Write the model's view of every node if a transition changed it
    /// (task-d135).
    fn observe(&mut self, label: &str) {
        let Some(mut t) = self.model_trace.take() else {
            return;
        };
        let views: Vec<Option<serde_json::Value>> =
            (0..self.n).map(|i| self.model_view(i)).collect();
        t.write(self.step, label, views);
        self.model_trace = Some(t);
    }

    /// Node `i` as the model sees it: its promise and synchronized ballot,
    /// its executed order and how much of it is durable, and its records
    /// below execution with their phase and dependencies. `None` while it
    /// is down.
    fn model_view(&self, i: u8) -> Option<serde_json::Value> {
        let node = &self.nodes[usize::from(i)];
        let (ballots, table) = match node.role.as_ref()? {
            Role::Leader(l) => (l.ballots(), l.table()),
            Role::Follower(f) => (f.ballots(), f.table()),
        };
        // A follower applies a Sync (its releases, demotions and entries)
        // once the Sync's row is durable, and the model installs it in one
        // step: until then the view keeps the ballot it was synchronized
        // at (`null` here, filled in by `ModelTrace::write`).
        let synced = match node.role.as_ref()? {
            Role::Follower(f) if ballots.synced().number > 0 && f.synced_selection().is_none() => {
                serde_json::Value::Null
            }
            _ => serde_json::json!(wire_ballot(&ballots.synced())),
        };
        let records: Vec<serde_json::Value> = table
            .records()
            .filter(|(_, r)| r.phase < coord_consensus::Phase::Executed)
            .map(|(c, r)| {
                serde_json::json!([
                    model_id(c),
                    format!("{:?}", r.phase),
                    r.deps.iter().map(model_id).collect::<Vec<_>>(),
                    r.payload.is_some(),
                ])
            })
            .collect();
        Some(serde_json::json!({
            "p": wire_ballot(&ballots.promised()),
            "y": synced,
            "x": node.executed.iter().map(model_id).collect::<Vec<_>>(),
            "d": node.durable_executed,
            "r": records,
        }))
    }

    fn fail(&self, what: &str) -> ! {
        if let Some(t) = &self.trace {
            for line in t {
                eprintln!("{line}");
            }
        }
        panic!(
            "protocol oracle, row {} at {} voters, seed {}, step {}: {what}",
            self.knobs.row, self.n, self.seed, self.step
        )
    }

    fn chance(&mut self, name: &str, per_million: u32) -> bool {
        per_million > 0 && self.rng.chance(name, per_million)
    }

    fn below(&mut self, name: &str, bound: usize) -> usize {
        self.rng.below(name, bound as u64) as usize
    }

    fn leader_index(&self) -> Option<u8> {
        (0..self.n).find(|i| {
            matches!(&self.nodes[usize::from(*i)].role, Some(Role::Leader(l)) if l.is_leading())
        })
    }

    /// Carry out a node's effects.
    fn handle(&mut self, i: u8, effects: Vec<Effect>) {
        #[cfg(debug_assertions)]
        self.check_premises(i);
        self.count_selection(i);
        for e in effects {
            match e {
                Effect::Persist(batch) => {
                    // Oracle 5: one journal record (design Section 13.1),
                    // counted as the journal admits it: `batch_bytes` of
                    // coord-storage (sixteen bytes per update and 64 per
                    // batch) plus the record header's allowance of 512,
                    // against `MAX_RECORD_BYTES` and `MAX_RECORD_UPDATES`
                    // of coord-journal-api. A batch past it is refused as
                    // `TooLarge` before it is queued. At capacity 32 with
                    // one-byte keys no batch comes near it: the check is
                    // vacuous at this scale, and there for a larger one.
                    let bytes: usize = batch
                        .updates
                        .iter()
                        .map(|u| u.key.len() + u.value.as_ref().map_or(0, Vec::len) + 16)
                        .sum::<usize>()
                        + 64
                        + 512;
                    if batch.updates.len() > 4_096 || bytes > 4 << 20 {
                        self.fail(&format!(
                            "node {i} wrote a journal record of {} updates and {bytes} bytes",
                            batch.updates.len()
                        ));
                    }
                    let mut batch = batch;
                    let follower =
                        matches!(self.nodes[usize::from(i)].role, Some(Role::Follower(_)));
                    if follower && self.knobs.payload_crash > 0 {
                        self.note_payload_window(i, &batch);
                    }
                    if follower && self.knobs.payload_fail > 0 && writes_payload_and_row(&batch) {
                        self.nodes[usize::from(i)].failable.insert(batch.barrier);
                    }
                    if follower && self.knobs.drop_payload_rows {
                        let payloads = Collection::PayloadV1.id();
                        batch
                            .updates
                            .retain(|u| u.collection != payloads || u.value.is_none());
                    }
                    let node = &mut self.nodes[usize::from(i)];
                    if let Some(Role::Leader(l)) = &node.role {
                        let votes = votes_in(l.quorum().ballot(), &batch);
                        if !votes.is_empty() {
                            node.votes.insert(batch.barrier, votes);
                        }
                    }
                    if let Some(promised) = node.promised() {
                        if node.stamps.len() > 4 * node.journal.len() + 64 {
                            let queued: BTreeSet<BarrierId> = node
                                .journal
                                .iter()
                                .filter_map(|e| match e {
                                    Entry::Batch(b) => Some(*b),
                                    Entry::Group(_) => None,
                                })
                                .collect();
                            node.stamps.retain(|b, _| queued.contains(b));
                        }
                        node.stamps.insert(batch.barrier, promised);
                    }
                    node.journal.push_back(Entry::Batch(batch.barrier));
                    node.storage.submit(batch);
                }
                Effect::SendWhenDurable {
                    requires,
                    to,
                    frame,
                    ..
                } => {
                    // Oracle 5: a protocol frame, and a Sync's entries. The
                    // frame bound, like the journal record's, is vacuous
                    // at this scale.
                    if frame.len() > 4 << 20 {
                        self.fail(&format!("node {i} sent a frame of {} bytes", frame.len()));
                    }
                    let message = ProtocolMessage::decode(&frame);
                    if let Ok(m) = &message {
                        self.check_vote_payload(i, m);
                    }
                    let (frame, message) = match message {
                        Ok(ProtocolMessage::ReportPage(p))
                            if self.knobs.hide_preaccepted_payloads =>
                        {
                            let p = hide_preaccepted(p);
                            (
                                ProtocolMessage::ReportPage(p.clone()).encode(),
                                Ok(ProtocolMessage::ReportPage(p)),
                            )
                        }
                        other => (frame, other),
                    };
                    // A proposal that waits on nothing left before its
                    // batch was durable: every other copy names the batch
                    // (task-d98).
                    if matches!(message, Ok(ProtocolMessage::RelayedProposal { .. })) {
                        self.stats.relayed_proposals += 1;
                    }
                    if let Ok(ProtocolMessage::ProposalFrame { proposals, .. }) = &message {
                        self.stats.frames += 1;
                        self.stats.framed += proposals.len();
                        self.stats.relayed_proposals +=
                            proposals.iter().filter(|p| p.payload.is_some()).count();
                    }
                    let proposed = match &message {
                        Ok(
                            ProtocolMessage::Proposal(p)
                            | ProtocolMessage::RelayedProposal { vote: p, .. },
                        ) => Some(p.ballot),
                        Ok(ProtocolMessage::ProposalFrame { ballot, .. }) => Some(*ballot),
                        _ => None,
                    };
                    if let Some(proposed) = proposed
                        && requires.is_empty()
                    {
                        self.stats.early_sends += 1;
                        if !self.nodes[usize::from(i)].journal.is_empty() {
                            self.window[usize::from(i)] = true;
                        }
                        self.note(|| format!("early node {i} -> {}", to.replica.0[0]));
                        // The negative control: the copy reaches the
                        // fast-set followers as well.
                        if self.knobs.early_to_fast_set {
                            let q = quorum(proposed, self.n);
                            if !q.fast_eligible(&to.replica) {
                                for f in q.fast_set().iter().map(|f| f.0[0]) {
                                    if f != i {
                                        self.net.push(Msg {
                                            from: i,
                                            to: f,
                                            frame: frame.clone(),
                                        });
                                    }
                                }
                            }
                        }
                    }
                    if let Ok(ProtocolMessage::Sync(d)) = &message
                        && d.entries.len()
                            > 5 * coord_consensus::max_report_entries(self.knobs.capacity)
                    {
                        self.fail(&format!(
                            "node {i} sent a Sync of {} entries",
                            d.entries.len()
                        ));
                    }
                    if let Ok(ProtocolMessage::Promise { ballot: b, .. }) = &message {
                        let node = &mut self.nodes[usize::from(i)];
                        if node
                            .promised_out
                            .is_none_or(|p| b.compare_same_epoch(&p).is_some_and(|o| o.is_gt()))
                        {
                            node.promised_out = Some(*b);
                        }
                    }
                    if let Ok(m) = &message {
                        self.cast(m);
                    }
                    if to == FRONTEND {
                        if !self.healing && self.chance("frontend-loss", self.knobs.frontend_loss) {
                            self.stats.frontend_losses += 1;
                            continue;
                        }
                        if let Ok(m) = message {
                            self.at_frontend(i, m);
                        }
                        continue;
                    }
                    // An acknowledgement to a voter other than the ballot's
                    // leader (task-d77).
                    if !self.healing {
                        let to_a_follower = match &message {
                            Ok(ProtocolMessage::FastAck(a)) => a.ballot.leader != to.replica,
                            Ok(ProtocolMessage::SlowAck(a)) => a.ballot.leader != to.replica,
                            _ => false,
                        };
                        if to_a_follower && self.chance("peer-ack-loss", self.knobs.peer_ack_loss) {
                            self.stats.peer_ack_losses += 1;
                            continue;
                        }
                    }
                    let to = to.replica.0[0];
                    // Cut off from its peers (task-d98's deposition).
                    if self.partition.is_some_and(|(p, _)| p == i || p == to) {
                        continue;
                    }
                    let msg = Msg { from: i, to, frame };
                    // Faults stop while healing: nothing is held back.
                    if !self.healing && self.chance("hold", self.knobs.hold) {
                        self.held.push(msg);
                    } else {
                        self.net.push(msg);
                    }
                }
                // A marked command's collector answers on a final release
                // naming the admission it submitted under (task-d100,
                // step A). The release may be lost on the way, as evidence
                // may.
                Effect::Released(released) => {
                    let c = released.established().command();
                    // A final release of a nothing: the refusal's bytes
                    // under its digest, as the collector knows one
                    // (`releases_a_nothing`). A leader names the admission
                    // only for a marked command, so an unmarked one's
                    // refusal carries none (Astra on #336).
                    //
                    // By its bytes only, marked or not: the collector holds
                    // a marked caller whose release names the marker but
                    // carries another result (`ReleaseNotAnswerable`), and
                    // such a release is a leader's wrong answer, which
                    // fails the run (Astra on #337).
                    let refusal = nothing_response(&c);
                    let nothing = !released.speculative()
                        && released.established().result_digest() == digest_of(&refusal)
                        && released.response() == refusal.as_slice();
                    if !released.speculative()
                        && !nothing
                        && released
                            .admission()
                            .as_ref()
                            .is_some_and(coord_consensus::is_nothing)
                    {
                        self.fail(&format!(
                            "node {i} released {} under the marker with a result other than the refusal",
                            short(&c)
                        ));
                    }
                    // A final release of the refusal is the leader's
                    // decision of a nothing, whether or not it reaches
                    // the frontend (task-d121).
                    if nothing {
                        self.decide_as(c, true, || format!("released by node {i}"));
                    }
                    let marked = self.marked.contains(&c) && !released.speculative();
                    if !(nothing || marked) {
                        continue;
                    }
                    // Lost on the way, it answers no one (Codex on #336).
                    if !self.healing && self.chance("frontend-loss", self.knobs.frontend_loss) {
                        continue;
                    }
                    // Delivered, it answers the command's held callers as
                    // refused (task-d121's C2b).
                    if nothing {
                        self.refuse_as_nothing(c, || format!("released by node {i}"));
                    }
                    if !marked {
                        continue;
                    }
                    if released.admission() == self.submitted.get(&c).copied()
                        && self.answered.insert(c)
                    {
                        self.stats.answered_on_release += 1;
                    }
                }
                _ => {}
            }
        }
    }

    /// Count the vote in what a follower sends, to its leader or to the
    /// frontend, whether or not it arrives: what is decided is decided by the
    /// votes cast. A leader's are counted from its rows ([`votes_in`]).
    fn cast(&mut self, message: &ProtocolMessage) {
        match message {
            ProtocolMessage::FastAck(a) => self.count_vote(Vote::Fast(a.clone())),
            ProtocolMessage::SlowAck(a) => self.count_vote(Vote::Slow(a.clone())),
            _ => {}
        }
    }

    /// Count `vote` as cast.
    fn count_vote(&mut self, vote: Vote) {
        let (b, command) = (vote.ballot(), vote.command());
        let n = self.n;
        let set = self
            .votes_cast
            .entry((b.number, b.leader, command, vote.admission()))
            .or_insert_with(|| VoteSet::new(quorum(b, n), command));
        // One that is counted already is refused.
        let _ = set.add(vote);
    }

    /// Hold the reports that node `i` selected from to the premises that the
    /// proofs of a selection leave to the replicas: they remember each
    /// decision that the votes cast in a lower ballot made, and no pass of the
    /// order check could drop one decided fast (task-d142).
    ///
    /// Asked once of the selection that a step leaves, whether it is the
    /// campaign's first or replaces one that waited for a payload. Only a
    /// debug build keeps what a selection was made from.
    #[cfg(debug_assertions)]
    fn check_premises(&mut self, i: u8) {
        let Some(Role::Follower(f)) = &self.nodes[usize::from(i)].role else {
            return;
        };
        let Some(c) = f.campaign_state() else {
            return;
        };
        let (Some(d), Some(asked)) = (c.decision(), c.asked()) else {
            return;
        };
        let this = (d.ballot, c.made());
        let last = self.premises_checked[usize::from(i)];
        if last == Some(this) {
            return;
        }
        self.premises_checked[usize::from(i)] = Some(this);
        self.stats.replaced += usize::from(last.is_some_and(|(b, _)| b == d.ballot));
        let who = f.own_decisions();
        let source = asked.source().expect("a selection has a source");
        assert_eq!(source, d.source_ballot);
        let executed = &self.nodes[usize::from(i)].executed;
        let ran: Vec<(CommandId, &BTreeSet<CommandId>)> =
            executed.iter().map(|c| (*c, &self.decided[c].0)).collect();
        if !in_one_order(d, &ran) {
            self.fail(&format!(
                "node {i}'s selection for {} fits in no one order after {:?}: {:?}, again {}",
                bn(&d.ballot),
                executed.last().map(short),
                d.entries
                    .values()
                    .map(|e| format!("{} after {}", short(&e.command), shorts(&e.deps)))
                    .collect::<Vec<_>>(),
                shorts(&d.reproposed.iter().copied().collect::<Vec<_>>())
            ));
        }
        // Nor does it carry what the candidate executed under other facts.
        let otherwise = executed.iter().find(|c| {
            let named = d.entries.get(c).and_then(|e| e.admission);
            named.is_some() && named != self.executed_under.get(c).copied()
        });
        if let Some(c) = otherwise {
            self.fail(&format!(
                "node {i}'s selection for {} has {} under other facts than it executed",
                bn(&d.ballot),
                short(c)
            ));
        }
        self.stats.in_one_order += 1;
        self.stats.across_a_gap += usize::from(
            d.entries
                .values()
                .any(|e| e.deps.iter().any(|on| d.reproposed.contains(on))),
        );
        let mut wanted: BTreeSet<CommandId> = BTreeSet::new();
        let mut before: BTreeSet<CommandId> = BTreeSet::new();
        for ((number, leader, command, _), votes) in &self.votes_cast {
            if *number >= d.ballot.number {
                continue;
            }
            let decisions = decisions(votes, self.n);
            let marked = self.marked.contains(command);
            // It takes the leader's own adoption, which it tells nobody of.
            if let [one] = &decisions[..]
                && one.path.is_none()
                && one.voted.contains(leader)
                && one.voted.len() == quorum(one.ballot, self.n).slow_size()
            {
                self.stats.remembered_by_leader += usize::from(marked);
            }
            if !decisions.is_empty() && before.insert(*command) {
                let again = self.named.contains(&(*number, *command));
                self.stats.remembered_again += usize::from(again && !marked);
            }
            for decision in decisions {
                let Some(how) = asked.recorded(&who, &decision) else {
                    self.fail(&format!(
                        "node {i}'s reports for {} don't remember {decision:?}: {:?}",
                        bn(&d.ballot),
                        asked.reports()
                    ));
                };
                self.stats.remembered[how as usize] += 1;
                self.stats.remembered_marked += usize::from(marked);
                if decision.path.is_some() && decision.ballot == source {
                    wanted.insert(decision.command);
                }
            }
        }
        let Some(order) = asked.order(&who, &wanted, 8) else {
            return;
        };
        self.stats.orders_checked += 1;
        if !order.entries_have_one || order.never_drops == Some(false) {
            self.fail(&format!(
                "node {i}'s selection for {} reads {order:?} for {}: {:?}",
                bn(&d.ballot),
                shorts(&wanted.iter().copied().collect::<Vec<_>>()),
                asked.reports()
            ));
        }
        self.stats.orders_too_wide += usize::from(order.never_drops.is_none());
    }

    /// The shadow collector: count what the frontend receives, as the
    /// collector does, and record what it learns.
    fn at_frontend(&mut self, from: u8, message: ProtocolMessage) {
        let (b, command) = match &message {
            ProtocolMessage::FastAck(a) => (a.ballot, a.command),
            ProtocolMessage::SlowAck(a) => (a.ballot, a.command),
            ProtocolMessage::LeaderReply {
                ballot: b, command, ..
            } => (*b, *command),
            // Another command is bound under this one's retry key: the
            // collector settles it as a conflict from the record of that
            // command (task-d22).
            ProtocolMessage::Refused {
                command,
                refusal: coord_consensus::SubmissionRefusal::OtherCommand { bound },
                ..
            } => {
                self.refused_for.insert(*command, *bound);
                return;
            }
            ProtocolMessage::Refused {
                command,
                refusal: coord_consensus::SubmissionRefusal::Forgotten,
                ..
            } => {
                self.forgotten.insert(*command);
                return;
            }
            ProtocolMessage::Refused {
                command,
                refusal: coord_consensus::SubmissionRefusal::DecidedNothing,
                ..
            } => {
                self.refuse_as_nothing(*command, || format!("by node {from}"));
                return;
            }
            _ => return,
        };
        let submitted = self.submitted.get(&command).copied();
        let set = self
            .shadow
            .entry((b.number, b.leader, command))
            .or_default()
            .count(self.n, from, (b, command), submitted, message);
        // The value is the one the counted votes accepted: an
        // acknowledgement under another admission is refused by the set
        // (`AdmissionConflict`), and says nothing of what was learned
        // (Codex on #336).
        let nothing = set.admission().as_ref().map(coord_consensus::is_nothing);
        if let Some(learned) = set.learned() {
            let deps = learned.deps().to_vec();
            if self.trace.is_some() && !self.decided.contains_key(&command) {
                let voted = format!(
                    "{:?}",
                    set.voted().iter().map(|r| r.0[0]).collect::<Vec<_>>()
                );
                let kind = format!("{learned:?}").chars().take(4).collect::<String>();
                self.note(|| {
                    format!(
                        "frontend learned {} in {} {kind} deps[{}] voters {voted}",
                        short(&command),
                        bn(&b),
                        shorts(&deps)
                    )
                });
            }
            if self.learned.insert(command) {
                self.stats.learned += 1;
            }
            self.decide(command, &deps, &format!("learned at the frontend in {b:?}"));
            if let Some(nothing) = nothing {
                self.decide_as(command, nothing, || {
                    format!("learned at the frontend in {}", bn(&b))
                });
            }
        }
    }

    fn decide(&mut self, command: CommandId, deps: &[CommandId], source: &str) {
        let set: BTreeSet<CommandId> = deps.iter().copied().collect();
        match self.decided.get(&command) {
            None => {
                self.decided.insert(command, (set, source.to_owned()));
            }
            Some((held, first)) if *held != set => self.fail(&format!(
                "{command:?} has two dependency sets: {held:?} ({first}) and {set:?} ({source})"
            )),
            Some(_) => {}
        }
    }

    /// Note `command` decided as nothing or with its payload, as `how`
    /// saw it (task-d121): one command has one decision, and one a
    /// submitter was answered as refused is never decided with its
    /// payload.
    fn decide_as(&mut self, command: CommandId, nothing: bool, how: impl FnOnce() -> String) {
        let value = |nothing: bool| {
            if nothing {
                "as nothing"
            } else {
                "with its payload"
            }
        };
        match self.decided_as.get(&command) {
            Some((was, first)) if *was != nothing => {
                let first = first.clone();
                self.fail(&format!(
                    "{} was decided {} ({first}) and {} ({})",
                    short(&command),
                    value(*was),
                    value(nothing),
                    how()
                ))
            }
            Some(_) => {}
            None => {
                let how = how();
                if !nothing && let Some(refused) = self.refused_as_nothing.get(&command) {
                    let refused = refused.clone();
                    self.fail(&format!(
                        "{} was decided with its payload ({how}) and answered as refused \
                         ({refused})",
                        short(&command)
                    ));
                }
                self.decided_as.insert(command, (nothing, how));
            }
        }
    }

    /// Note a submitter answered that `command` was decided as nothing,
    /// as `how` says (task-d121): it must never take effect.
    fn refuse_as_nothing(&mut self, command: CommandId, how: impl FnOnce() -> String) {
        if let Some((false, first)) = self.decided_as.get(&command) {
            let first = first.clone();
            self.fail(&format!(
                "{} was answered as refused ({}) and decided with its payload ({first})",
                short(&command),
                how()
            ));
        }
        self.refused_as_nothing.entry(command).or_insert_with(how);
    }

    /// Change roles as `coordd`'s driver does (`Node::change_role`).
    fn convert(&mut self, i: u8) {
        // Read before the node is borrowed: whether the selection this
        // node bound, if it bound one, is superseded already. Every path
        // that steps a follower ends here (`step_node_input`, `execute`,
        // `campaign`, `timers`), and a node that won is converted here, so
        // this is read in the step that bound it. No promise row changes
        // between the bind and this read: `handle` only submits writes,
        // and a write completes only in a `complete` step of the node
        // that wrote it, one journal entry at a time.
        let superseded = match &self.nodes[usize::from(i)].role {
            Some(Role::Follower(f)) => f.won().is_some_and(|d| self.superseded(&d.ballot)),
            _ => false,
        };
        let node = &mut self.nodes[usize::from(i)];
        let effects = match node.role.take() {
            Some(Role::Leader(l)) if l.deposed() => {
                let q = l.config_quorum();
                let pending = l.pending_sync().cloned();
                let mut f = Follower::from_recovered(l.into_recovered(), q);
                f.set_selection_rules(rules(&self.knobs));
                f.set_report_wait(report_wait_on() && !self.knobs.no_report_wait);
                // A new machine: its examinations count from here, against
                // what it is given from here, its own carried selection
                // included (task-d34), bounded by the table.
                self.sync_work[usize::from(i)] = 2 * self.knobs.capacity as u64;
                let effects = match pending {
                    Some((from, d)) => {
                        self.sync_work[usize::from(i)] += sync_size(&d);
                        let most = &mut self.sync_entries[usize::from(i)];
                        *most = (*most).max(sync_entries(&d));
                        f.on_sync(from, d)
                    }
                    None => Vec::new(),
                };
                node.role = Some(Role::Follower(f));
                self.window[usize::from(i)] = false;
                self.behind_counted[usize::from(i)] = None;
                self.behind_undecided_seen[usize::from(i)] = 0;
                self.report_waits_seen[usize::from(i)] = 0;
                self.commit_dependency_refusals_seen[usize::from(i)] = 0;
                self.held_for_execution_seen[usize::from(i)] = 0;
                self.kept_by_drop_seen[usize::from(i)] = 0;
                self.report_wait_timers[usize::from(i)] = None;
                if let Some(t) = self.trace.as_mut() {
                    t.push_back(format!("{:>5} node {i} deposed", self.step));
                }
                effects
            }
            Some(Role::Follower(f)) if f.won().is_some() => {
                let decision = f.won().cloned().expect("won");
                if let Some(t) = self.trace.as_mut()
                    && let Some(c) = f.campaign_state()
                {
                    if let Ok(w) = std::env::var("PROTOCOL_SIM_WATCH") {
                        for r in c.reports() {
                            for e in r.entries.iter().filter(|e| short(&e.command) == w) {
                                t.push_back(format!(
                                    "{:>5} report of {} for {}: {e:?}",
                                    self.step,
                                    r.replica.0[0],
                                    bn(&r.ballot)
                                ));
                            }
                        }
                    }
                    for r in c.reports() {
                        t.push_back(format!(
                            "{:>5} node {i} selected from {} synced {} [{}]",
                            self.step,
                            r.replica.0[0],
                            bn(&r.committed_ballot),
                            r.entries
                                .iter()
                                .map(|e| format!(
                                    "{}:{:?}<{}>",
                                    short(&e.command),
                                    e.phase,
                                    shorts(&e.deps)
                                ))
                                .collect::<Vec<_>>()
                                .join(" ")
                        ));
                    }
                }
                let paths = f.catch_up_paths();
                self.stats.stopped_ballot += paths.stopped_ballot;
                self.stats.stopped_stale += paths.stopped_stale;
                self.stats.stopped_undecided += paths.stopped_undecided;
                self.stats.asked_ahead += paths.asked_ahead;
                self.stats.taken_ahead += paths.taken_ahead;
                let passes = f.learn_passes();
                self.stats.storage_passes_skipped += passes.skipped_storage;
                self.stats.storage_passes_skipped_campaigning += passes.skipped_storage_campaigning;
                self.stats.storage_passes_skipped_window += passes.skipped_storage_window;
                let drops = f.unreported_drops();
                self.stats.unreported_drops += drops.undecided;
                self.stats.bound_unreported += drops.bound_decided;
                self.stats.bound_unreported_undecided += drops.bound_undecided;
                // What this selection decided as nothing, both kinds: a
                // re-proposal proposed as nothing, and an adopted entry
                // marked (Astra on #337). The campaign counts only its
                // own decisions: a nothing an earlier ballot decided,
                // which the Sync carries as a marked entry
                // (`decision.nothing` holds only this selection's), is
                // counted as carried, not again.
                let Some(fresh) = f
                    .campaign_state()
                    .map(coord_consensus::Campaign::decided_nothing)
                else {
                    self.fail(&format!("node {i} won without the campaign that selected"));
                };
                let marked = decision
                    .entries
                    .values()
                    .filter(|e| {
                        e.admission
                            .as_ref()
                            .is_some_and(coord_consensus::is_nothing)
                    })
                    .count();
                let named = u64::try_from(decision.nothing.len() + marked).unwrap_or(u64::MAX);
                // The count is taken before the re-proposals are bounded
                // (`within_bound`): a nothing counted and then trimmed
                // would read as fewer carried, not as a mismatch (Gemini
                // on #338).
                if fresh > named {
                    self.fail(&format!(
                        "node {i} won a selection that counted {fresh} nothings and names {named}"
                    ));
                }
                // Every command decided so far is carried under its one
                // dependency set by each selection bound after it, and never
                // re-proposed (task-d123's oracle at selection time). A
                // selection can leave a command out: its reporters executed
                // and forgot it. The candidate's own executions are carried
                // at COMMIT from its rows, which the execution oracle reads.
                // Found at selection time, a fast decision dropped by the
                // order check fails here, before any voter executes it.
                //
                // Not a selection already superseded when it binds: one
                // held past a later ballot that a quorum durably promised
                // and that decided the command, by its payload wait
                // (seeds 20/5/755 and 20/3/704, rule on) or by its own
                // durable write (23/5/558, traced rule off). It can't
                // have what it proposes accepted by a quorum, and is
                // counted instead (`Stats::superseded_binds`).
                let executed: BTreeSet<CommandId> = node.executed.iter().copied().collect();
                for (c, (deps, source)) in &self.decided {
                    if executed.contains(c) {
                        continue;
                    }
                    let held: Vec<CommandId> = deps.iter().copied().collect();
                    let other_deps = decision
                        .entries
                        .get(c)
                        .is_some_and(|e| e.deps.iter().copied().collect::<BTreeSet<_>>() != *deps);
                    if superseded && (decision.reproposed.contains(c) || other_deps) {
                        self.stats.superseded_binds += 1;
                        if let Some(t) = self.trace.as_mut() {
                            t.push_back(format!(
                                "{:>5} node {i} bound {} superseded, with {} decided after [{}]",
                                self.step,
                                bn(&decision.ballot),
                                short(c),
                                shorts(&held)
                            ));
                        }
                        continue;
                    }
                    if decision.reproposed.contains(c) {
                        self.fail(&format!(
                            "node {i} bound {} re-proposing {}, decided after [{}] ({source})",
                            bn(&decision.ballot),
                            short(c),
                            shorts(&held)
                        ));
                    }
                    if let Some(e) = decision.entries.get(c)
                        && e.deps.iter().copied().collect::<BTreeSet<_>>() != *deps
                    {
                        self.fail(&format!(
                            "node {i} bound {} carrying {} after [{}], decided after [{}] ({source})",
                            bn(&decision.ballot),
                            short(c),
                            shorts(&e.deps),
                            shorts(&held)
                        ));
                    }
                }
                // Its budget covers the selection it won with, which may have
                // been made, bound and won since the budgets were last
                // checked (Astra on #487).
                assert!(
                    sync_entries(&decision) <= self.sync_entries[usize::from(i)],
                    "node {i} won with a selection its budget did not count"
                );
                self.stats.nothing_selected += u32::try_from(fresh).unwrap_or(u32::MAX);
                self.stats.nothing_marked +=
                    u32::try_from(fresh.saturating_sub(decision.nothing.len() as u64))
                        .unwrap_or(u32::MAX);
                self.stats.nothing_carried +=
                    u32::try_from(named.saturating_sub(fresh)).unwrap_or(u32::MAX);
                let q = f.quorum().clone();
                let names = decision.entries.keys().chain(&decision.reproposed);
                self.named
                    .extend(names.map(|c| (decision.ballot.number, *c)));
                let (mut l, effects) = Leader::from_recovered(f.into_recovered(), q, &decision);
                l.set_learning(LearningMode::Full);
                l.observe_learning();
                // The node's setting, given to every leader it becomes,
                // as `coordd`'s node does (task-d98).
                l.set_early_proposal(self.knobs.early);
                l.set_batch_frames(self.knobs.frames > 0);
                node.role = Some(Role::Leader(l));
                if let Some(t) = self.trace.as_mut() {
                    t.push_back(format!(
                        "{:>5} node {i} leads {}",
                        self.step,
                        describe(&ProtocolMessage::Sync(decision))
                    ));
                }
                effects
            }
            other => {
                node.role = other;
                return;
            }
        };
        self.handle(i, effects);
    }

    fn step_node(&mut self, i: u8, event: Event) {
        self.step_node_input(i, Input::Event(event));
    }

    fn step_node_input(&mut self, i: u8, input: Input) {
        let label = if self.model_trace.is_some() {
            format!("{i} {}", input_label(&input))
        } else {
            String::new()
        };
        let decided_before = match &self.nodes[usize::from(i)].role {
            Some(Role::Follower(f)) => f.campaign_state().and_then(|c| c.decision()).is_some(),
            _ => true,
        };
        let watched_reports = match &self.nodes[usize::from(i)].role {
            Some(Role::Follower(f)) if std::env::var_os("PROTOCOL_SIM_WATCH").is_some() => {
                f.campaign_state().map(|c| c.reports().to_vec())
            }
            _ => None,
        };
        let phase_watch: Option<(CommandId, Option<coord_consensus::Phase>, Vec<CommandId>)> =
            std::env::var("PROTOCOL_SIM_WATCH_PHASE")
                .ok()
                .and_then(|w| {
                    let c = self
                        .order
                        .iter()
                        .chain(self.offers.keys())
                        .find(|c| short(c) == w)
                        .copied()?;
                    let deps = match &self.nodes[usize::from(i)].role {
                        Some(Role::Leader(l)) => l.table().record(&c).map(|r| r.deps.clone()),
                        Some(Role::Follower(f)) => f.table().record(&c).map(|r| r.deps.clone()),
                        None => None,
                    };
                    Some((c, self.phase(i, &c), deps.unwrap_or_default()))
                });
        let acked = match &input {
            Input::Event(Event::Peer(m)) => match ProtocolMessage::decode(m.frame()) {
                Ok(ProtocolMessage::FastAck(a)) => Some(a.command),
                Ok(ProtocolMessage::SlowAck(a)) => Some(a.command),
                _ => None,
            },
            _ => None,
        };
        let effects = self.nodes[usize::from(i)].step_input(input);
        // What each command counted here was decided as (task-d121).
        let mut counted_as: Vec<(CommandId, bool)> = Vec::new();
        match &mut self.nodes[usize::from(i)].role {
            Some(Role::Leader(l)) => {
                for c in l.take_learned() {
                    if let Some(r) = l.table().record(&c) {
                        counted_as.push((c, r.is_nothing()));
                    }
                    self.counted.insert(c);
                }
            }
            Some(Role::Follower(f)) => {
                let held = f.syncs_held_for_execution();
                let seen = &mut self.held_for_execution_seen[usize::from(i)];
                self.stats.held_for_execution += held.saturating_sub(*seen);
                *seen = held;
                if let Some(c) = acked
                    && let Some(r) = f.table().record(&c)
                    && r.phase >= coord_consensus::Phase::Commit
                {
                    counted_as.push((c, r.is_nothing()));
                    self.counted.insert(c);
                }
            }
            None => {}
        }
        for (c, nothing) in counted_as {
            self.decide_as(c, nothing, || format!("counted at node {i}"));
        }
        let mut watch_notes: Vec<String> = Vec::new();
        if let Some((c, before, deps_before)) = phase_watch {
            let deps = match &self.nodes[usize::from(i)].role {
                Some(Role::Leader(l)) => l.table().record(&c).map(|r| r.deps.clone()),
                Some(Role::Follower(f)) => f.table().record(&c).map(|r| r.deps.clone()),
                None => None,
            }
            .unwrap_or_default();
            let after = self.phase(i, &c);
            if after != before || deps != deps_before {
                watch_notes.push(format!(
                    "node {i} {} {before:?}<{}> -> {after:?}<{}>",
                    short(&c),
                    shorts(&deps_before),
                    shorts(&deps)
                ));
            }
        }
        if let Some(reports) = watched_reports
            && let Ok(w) = std::env::var("PROTOCOL_SIM_WATCH")
            && let Some(Role::Follower(f)) = &self.nodes[usize::from(i)].role
            && f.campaign_state().is_none()
        {
            for r in &reports {
                let e = r.entries.iter().find(|e| short(&e.command) == w);
                let after: Vec<String> = r
                    .entries
                    .iter()
                    .filter(|e| e.deps.iter().any(|d| short(d) == w))
                    .map(|e| format!("{}:{:?}", short(&e.command), e.phase))
                    .collect();
                watch_notes.push(format!(
                    "node {i} campaign ended; report {} synced {} {:?} named by [{}]",
                    r.replica.0[0],
                    bn(&r.committed_ballot),
                    e.map(|e| (e.phase, shorts(&e.deps), e.seqnum)),
                    after.join(" ")
                ));
            }
        }
        if !decided_before
            && let Ok(w) = std::env::var("PROTOCOL_SIM_WATCH")
            && let Some(Role::Follower(f)) = &self.nodes[usize::from(i)].role
            && let Some(c) = f.campaign_state()
            && let Some(d) = c.decision()
        {
            let lines: Vec<String> = c
                .reports()
                .iter()
                .map(|r| {
                    let e = r.entries.iter().find(|e| short(&e.command) == w);
                    format!(
                        "  from {} synced {} {:?}",
                        r.replica.0[0],
                        bn(&r.committed_ballot),
                        e.map(|e| (e.phase, shorts(&e.deps), e.seqnum, e.payload_present))
                    )
                })
                .collect();
            if std::env::var_os("PROTOCOL_SIM_WATCH_ALL").is_some() {
                for r in c.reports() {
                    let all: Vec<String> = r
                        .entries
                        .iter()
                        .map(|e| {
                            format!(
                                "{}:{:?}<{}>s{}p{:02x}",
                                short(&e.command),
                                e.phase,
                                shorts(&e.deps),
                                e.seqnum,
                                e.path.0[0]
                            )
                        })
                        .collect();
                    let text = format!("  report {} [{}]", r.replica.0[0], all.join(" "));
                    watch_notes.push(text);
                }
                let sel: Vec<String> = d
                    .entries
                    .values()
                    .map(|e| format!("{}:{:?}<{}>", short(&e.command), e.phase, shorts(&e.deps)))
                    .collect();
                watch_notes.push(format!("  selection [{}]", sel.join(" ")));
            }
            let fate = if d.entries.keys().any(|c| short(c) == w) {
                "selected"
            } else if d.reproposed.iter().any(|c| short(c) == w) {
                "re-proposed"
            } else {
                "absent"
            };
            let text = format!(
                "node {i} decided {} with {w} {fate}:\n{}",
                bn(&d.ballot),
                lines.join("\n")
            );
            watch_notes.push(text);
        }
        for text in watch_notes {
            self.note(|| text);
        }
        if !decided_before {
            self.check_left_out(i);
        }
        self.handle(i, effects);
        self.convert(i);
        self.fence(i);
        self.observe(&label);
    }

    /// Fence node `i`'s store at its promise once the promise has moved
    /// past the last fence (`Knobs::fence`), after the step that promised:
    /// what is still queued under a ballot left behind is refused,
    /// definitely not committed, in journal order, and fed to the machine;
    /// the rest is kept, in order.
    ///
    /// Not where `coordd` fences (#314 review). Its voter fences in
    /// `Voter::follow_machine` before `Node::change_role`, having journaled
    /// what was queued first, so a deposed leader is still the leader when
    /// the refusals reach it, and retries them (`Leader::retry_proposal`).
    /// Here the fence runs after [`Sim::convert`], so the follower the
    /// leader became takes the refusals, and no row runs a leader's retry
    /// across a deposition.
    fn fence(&mut self, i: u8) {
        if self.knobs.fence != Fence::On {
            return;
        }
        let node = &mut self.nodes[usize::from(i)];
        let Some(promised) = node.promised() else {
            return;
        };
        if node.fenced.is_some_and(|f| !obsolete(&f, &promised)) {
            return;
        }
        node.fenced = Some(promised);
        // An execution group queued behind a batch the fence refuses is
        // lost with it, as `coordd` loses a group whose batch is
        // definitely not journaled: met where the node lowers
        // (`Node::lower_once`) or by the applier (`GroupLost`), the node
        // stops and the replica restarts from its journal. `coordd`'s
        // fence path itself loses none, since it journals what it queued
        // (`Voter::fence`). Kept, the group went durable over
        // the refused row, and a restart reported the execution beside
        // the older row it had replaced (task-d124: protocol_sim rows 19,
        // 22 and 23, stopped as `IncompatibleAccepted`).
        let mut behind_refused = false;
        let group_lost = node.journal.iter().any(|e| match e {
            Entry::Batch(b) => {
                behind_refused |= node.stamps.get(b).is_some_and(|s| obsolete(s, &promised));
                false
            }
            Entry::Group(_) => behind_refused,
        });
        if group_lost {
            // Nothing queued completes from here: the restart, at the
            // top of the next step, discards it with the journal. Not
            // here, inside a step the caller goes on with.
            node.journal.clear();
            self.restart_owed.insert(i);
            self.stats.fence_restarts += 1;
            self.note(|| {
                format!(
                    "fenced node {i} at {}: an execution group lost",
                    bn(&promised)
                )
            });
            return;
        }
        let mut refused = Vec::new();
        let stamps = &node.stamps;
        node.journal.retain(|e| match e {
            Entry::Batch(b) if stamps.get(b).is_some_and(|s| obsolete(s, &promised)) => {
                refused.push(*b);
                false
            }
            _ => true,
        });
        let error = coord_core::event::StorageError::DefinitelyNotCommitted;
        for barrier in refused {
            let node = &mut self.nodes[usize::from(i)];
            node.stamps.remove(&barrier);
            node.failable.remove(&barrier);
            if !node.storage.fail(barrier, error) {
                continue;
            }
            self.stats.fenced += 1;
            self.note(|| format!("fenced node {i} {barrier:?} at {}", bn(&promised)));
            if self.nodes[usize::from(i)].role.is_none() {
                continue;
            }
            self.step_node(
                i,
                Event::Storage(StorageEvent::Failed {
                    barrier_id: barrier,
                    error,
                }),
            );
        }
    }

    fn admit(&mut self, seq: u64, key: u8, variant: u8, at: &[u8]) -> CommandId {
        let mut value = seq.to_be_bytes().to_vec();
        value.push(variant);
        let request = LogicalRequest::new(
            NamespaceId([5; 16]),
            CanonicalOperation::Put(PutOp {
                key: vec![key],
                value,
                lease: None,
                prev_kv: false,
            }),
        );
        let rk = RetryKey {
            cluster_id: ClusterId([1; 16]),
            domain_id: DomainId([2; 16]),
            session_id: SessionId([3; 16]),
            client_instance_id: ClientInstanceId([4; 16]),
            request_sequence: RequestSequence::new(seq).unwrap(),
        };
        let frame = MessageV1::Request(RequestV1::new(rk, &request, 0, 0).unwrap())
            .encode()
            .unwrap();
        let command = CommandId::derive(&rk, &request).unwrap();
        let host = at.first().copied().unwrap_or(0);
        let fresh = !self.offers.contains_key(&command);
        if fresh && self.chance("answer-on-release", self.knobs.answer_on_release) {
            self.marked.insert(command);
        }
        // Relayed (task-d102): to the leader among the hosts, or the
        // first host where none leads, which refuses it. Only a
        // presentation no leader took falls back to every host.
        let mut at = at.to_vec();
        if self.marked.contains(&command) && self.chance("relay", self.knobs.relay) {
            let leader = at.iter().copied().find(|&i| {
                self.nodes[usize::from(i)].alive()
                    && matches!(self.nodes[usize::from(i)].role, Some(Role::Leader(_)))
            });
            let target = leader.or_else(|| at.first().copied());
            if let Some(t) = target
                && self.nodes[usize::from(t)].alive()
            {
                let before = self.holds(t, &command);
                self.present(command, &frame, t, true);
                // Held at a leader, now or already (a duplicate is the
                // leader's to answer): nothing falls back.
                if leader.is_some() && self.holds(t, &command) {
                    if !before {
                        self.stats.relayed += 1;
                    }
                    at.clear();
                } else {
                    self.stats.relay_fallbacks += 1;
                }
            }
        }
        let at = at.as_slice();
        self.offers.entry(command).or_insert(Offer {
            seq,
            key,
            variant,
            host,
        });
        self.note(|| format!("admit {} seq {seq}/{variant} at {at:?}", short(&command)));
        for &i in at {
            if !self.nodes[usize::from(i)].alive() {
                continue;
            }
            self.present(command, &frame, i, false);
        }
        command
    }

    /// Present `frame` at node `i` as its collector's submission, relayed
    /// to it alone as its ballot's leader or not (task-d102).
    fn present(&mut self, command: CommandId, frame: &[u8], i: u8, relayed: bool) {
        let receipt = AdmissionReceipt::submitting(
            VerifierToken::for_boundary(),
            AttestedAdmission {
                cluster: ClusterId([1; 16]),
                domain: DomainId([2; 16]),
                session: SessionId([3; 16]),
                rule_generation: 1,
                scope_ceiling: u32::MAX,
                receipt_id: Digest32([9; 32]),
                admitted_at_ticks: 0,
            },
        );
        self.submitted.insert(
            command,
            coord_core::capability::admission_digest(Some(&receipt.facts()), 0),
        );
        let known = self.holds(i, &command);
        // The voter's door marks the command before the machine steps
        // the presentation (task-d100, step A).
        // A relayed one (task-d102) is marked by the relay mark, which
        // the machine applies once it derives the command.
        if relayed {
            match self.nodes[usize::from(i)].role.as_mut() {
                Some(Role::Leader(l)) => l.mark_next_relayed(),
                Some(Role::Follower(f)) => f.mark_next_relayed(),
                None => {}
            }
        } else if self.marked.contains(&command) {
            match self.nodes[usize::from(i)].role.as_mut() {
                Some(Role::Leader(l)) => l.mark_answer_on_release(command),
                Some(Role::Follower(f)) => f.mark_answer_on_release(command),
                None => {}
            }
        }
        self.step_node(
            i,
            Event::Admitted(AdmittedRequest {
                receipt,
                frame: frame.to_vec(),
            }),
        );
        // A duplicate of a marked command its leader executed: the
        // daemon publishes the release again from its retry record,
        // which answers the collector when the record is there and
        // names the admission it submitted under.
        let again = match self.nodes[usize::from(i)].role.as_mut() {
            Some(Role::Leader(l)) => l.take_release_again(),
            _ => Vec::new(),
        };
        for (c, _, admission) in again {
            self.stats.released_again += 1;
            let recorded = self.nodes[usize::from(i)].executed.contains(&c);
            if recorded && self.submitted.get(&c) == Some(&admission) && self.answered.insert(c) {
                self.stats.answered_on_release += 1;
            }
        }
        // Oracle 5: new work is admitted only into the table's
        // unreserved part (task-d24). Work that finishes a decision
        // -- a command a Sync or a campaign selected, or whose turn
        // has come -- takes the reserve and does not stay in
        // PRE-ACCEPT.
        if !known && self.phase(i, &command) == Some(coord_consensus::Phase::PreAccept) {
            let records = self.table_len(i);
            let capacity = self.knobs.capacity;
            if records > capacity - capacity / coord_consensus::RECOVERY_RESERVE_PARTS {
                self.fail(&format!(
                    "node {i} admitted {} into the reserve: {records} records",
                    short(&command)
                ));
            }
        }
    }

    fn admit_next(&mut self) {
        for _ in 0..self.knobs.burst {
            if self.admitted >= self.knobs.commands {
                return;
            }
            self.admitted += 1;
            let seq = self.admitted;
            let key = if self.knobs.one_key {
                1
            } else {
                self.below("key", 4) as u8
            };
            let leader = self.leader_index();
            let mut at: Vec<u8> = Vec::new();
            for i in 0..self.n {
                if self.chance("reach", self.knobs.reach) {
                    at.push(i);
                }
            }
            if at.is_empty() {
                at.push(self.below("reach-one", usize::from(self.n)) as u8);
            }
            if self.knobs.followers_first
                && let Some(l) = leader
                && let Some(p) = at.iter().position(|i| *i == l)
            {
                at.remove(p);
                let later = self.step + 1 + self.below("owed", 200) as u32;
                self.owed_to_leader.push((later, seq, key));
            }
            self.admit(seq, key, 0, &at);
            if self.chance("retry", self.knobs.retry) {
                let later = self.step + 1 + self.below("retry-at", 400) as u32;
                let mut nodes: Vec<u8> = Vec::new();
                for i in 0..self.n {
                    if self.knobs.retry_reach >= 1_000_000
                        || self.chance("retry-reach", self.knobs.retry_reach)
                    {
                        nodes.push(i);
                    }
                }
                let variant = u8::from(self.chance("new-payload", self.knobs.new_payload));
                self.retries.push(Retry {
                    at_step: later,
                    seq,
                    key,
                    variant,
                    nodes,
                });
            }
        }
    }

    fn due_admissions(&mut self) {
        let now = self.step;
        let owed: Vec<(u32, u64, u8)> = self
            .owed_to_leader
            .iter()
            .copied()
            .filter(|o| o.0 <= now)
            .collect();
        self.owed_to_leader.retain(|o| o.0 > now);
        for (_, seq, key) in owed {
            if let Some(l) = self.leader_index() {
                self.admit(seq, key, 0, &[l]);
            }
        }
        let due: Vec<Retry> = {
            let (due, keep): (Vec<Retry>, Vec<Retry>) = core::mem::take(&mut self.retries)
                .into_iter()
                .partition(|r| r.at_step <= now);
            self.retries = keep;
            due
        };
        for retry in due {
            self.admit(retry.seq, retry.key, retry.variant, &retry.nodes);
        }
    }

    fn deliver(&mut self) {
        let k = self.below("pick", self.net.len());
        let msg = if self.chance("dup", self.knobs.dup) {
            let m = &self.net[k];
            Msg {
                from: m.from,
                to: m.to,
                frame: m.frame.clone(),
            }
        } else {
            self.net.swap_remove(k)
        };
        if self.chance("loss", self.knobs.loss) {
            return;
        }
        self.deliver_msg(msg);
    }

    /// Hand one message to its node.
    fn deliver_msg(&mut self, msg: Msg) {
        if !self.nodes[usize::from(msg.to)].alive() {
            return;
        }
        // Cut off from its peers (task-d98's deposition).
        if self
            .partition
            .is_some_and(|(p, _)| p == msg.to || p == msg.from)
        {
            return;
        }
        if self.trace.is_some() {
            let d = ProtocolMessage::decode(&msg.frame)
                .map_or_else(|e| format!("{e:?}"), |m| describe(&m));
            let (f, t) = (msg.from, msg.to);
            self.note(|| format!("deliver {f}->{t} {d}"));
        }
        // A catch-up ask is answered by the donor's runtime from its
        // durable rows, not by its machine (task-d08).
        if let Ok(ProtocolMessage::CatchUpRequest { ballot: b, after }) =
            ProtocolMessage::decode(&msg.frame)
        {
            // `coordd`'s donor answers at any ballot of its epoch
            // (`Node::serve_catch_up`, task-d81): what it executed is a
            // prefix of the one executed order, whatever ballot it is
            // synchronized at.
            let epoch = match &self.nodes[usize::from(msg.to)].role {
                Some(Role::Leader(l)) => Some(l.config_quorum().ballot().epoch),
                Some(Role::Follower(f)) => Some(f.quorum().ballot().epoch),
                None => None,
            };
            if epoch != Some(b.epoch) {
                return;
            }
            // An empty page is no page: `coordd`'s donor leaves the ask
            // unanswered and counts why (`Node::serve_catch_up`, Astra on
            // #336), and the asker asks again.
            //
            // Since #312 finding 3 `coordd`'s donor answers an ask past
            // its frontier with that frontier and no command. The
            // simulator leaves it out: the follower only counts it
            // (`CatchUpPaths::level`, pinned in `tests/catch_up.rs`), and
            // only `coordd`'s pacer reads the count, which this
            // simulator's own asking stands in for. Sent, the extra
            // frames moved the pinned seeds off the moments they pin.
            let Some(page) = self.page(msg.to, b, after) else {
                return;
            };
            self.stats.catch_up_pages += 1;
            if let ProtocolMessage::CatchUpPage { entries, .. } = &page {
                self.stats.undecided_served +=
                    entries.iter().filter(|e| e.decided.is_none()).count() as u64;
                self.stats.nothing_served +=
                    entries.iter().filter(|e| e.payload.is_none()).count() as u64;
            }
            self.net.push(Msg {
                from: msg.to,
                to: msg.from,
                frame: page.encode(),
            });
            return;
        }
        if let Ok(ProtocolMessage::Sync(d)) = ProtocolMessage::decode(&msg.frame)
            && matches!(
                self.nodes[usize::from(msg.to)].role,
                Some(Role::Follower(_))
            )
        {
            self.sync_work[usize::from(msg.to)] += sync_size(&d);
            self.given_sync(msg.to, &d);
        }
        if let Ok(ProtocolMessage::CatchUpPage { entries, .. }) =
            ProtocolMessage::decode(&msg.frame)
        {
            let most = &mut self.pulled_entries[usize::from(msg.to)];
            *most = (*most).max(entries.len());
            if !entries.is_empty() {
                self.donor_of[usize::from(msg.to)] = Some(msg.from);
            }
        }
        let event = Event::Peer(AuthenticatedPeerMessage::new(
            PeerProvenance::from_transport(
                r(msg.from),
                ReplicaIncarnation::new(1).unwrap(),
                coord_types::wire_v1::PeerRole::Voter,
                1,
            ),
            msg.frame,
        ));
        self.step_node(msg.to, event);
    }

    /// Whether `donor` serves `command` with no decided record
    /// ([`Knobs::forget_rows`]): one donor a drawn command, while another
    /// voter has executed it and can serve its record; with
    /// [`Knobs::forget_everywhere`], every donor.
    fn withholds(&self, donor: u8, command: &CommandId) -> bool {
        let b = command.as_bytes();
        let salt = (self.seed as u32).wrapping_mul(0x9E37_79B9);
        let draw = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) ^ salt;
        if draw % 1_000_000 >= self.knobs.forget_rows {
            return false;
        }
        if self.knobs.forget_everywhere {
            return true;
        }
        let which = u32::from_le_bytes([b[4], b[5], b[6], b[7]]) ^ salt;
        which % u32::from(self.n) == u32::from(donor) && self.executed_elsewhere(donor, command)
    }

    /// Whether a voter other than `donor` has executed `command` durably,
    /// as its pages would serve it.
    fn executed_elsewhere(&self, donor: u8, command: &CommandId) -> bool {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(j, _)| *j != usize::from(donor))
            .any(|(_, n)| n.executed[..n.durable_executed].contains(command))
    }

    /// What `coordd` serves for a catch-up ask at `ballot` after
    /// `after`: the donor's executed commands from there, each with its
    /// durable payload and dependency row, stopping at the first it
    /// cannot show. A command executed as nothing goes with no payload
    /// and its nothing row, and its result is the canonical refusal; the
    /// result of each command after it reads the order as its executor
    /// did, without the nothings (task-d121, as `complete` executes).
    /// None where it can show no command after `after`, as `coordd`'s
    /// `catch_up::page` has none.
    fn page(&self, donor: u8, ballot: Ballot, after: ExecutionPosition) -> Option<ProtocolMessage> {
        let node = &self.nodes[usize::from(donor)];
        let payloads: BTreeMap<CommandId, coord_consensus::PayloadRecordV1> =
            payload_rows(&node.storage).into_iter().collect();
        let rows: BTreeMap<CommandId, CommandRecord> =
            dependency_rows(&node.storage).into_iter().collect();
        // Its durable executions: what its store holds (task-d90).
        let executed = &node.executed[..node.durable_executed];
        let mut entries = Vec::new();
        let as_nothing = |x: &CommandId| self.executed_as_nothing.get(x) == Some(&true);
        for (i, c) in executed
            .iter()
            .enumerate()
            .skip(usize::try_from(after.get()).unwrap_or(usize::MAX))
            .take(self.knobs.page)
        {
            let decided = rows.get(c).cloned().filter(|_| !self.withholds(donor, c));
            let (payload, response) = if as_nothing(c) {
                // Whole only with its nothing row: that is all it is.
                if !decided.as_ref().is_some_and(CommandRecord::is_nothing) {
                    break;
                }
                (None, nothing_response(c))
            } else {
                let Some(payload) = payloads.get(c) else {
                    break;
                };
                let effective: Vec<CommandId> = executed[..i]
                    .iter()
                    .filter(|x| !as_nothing(x))
                    .copied()
                    .collect();
                let response = response_of(&effective, c, |x| self.offers.get(x).map(|o| o.key));
                (Some(payload.clone()), response)
            };
            entries.push(coord_consensus::CatchUpEntry {
                command: *c,
                payload,
                decided,
                position: ExecutionPosition::new(i as u64 + 1).unwrap(),
                revision: None,
                result_digest: digest_of(&response),
            });
        }
        if entries.is_empty() {
            return None;
        }
        Some(ProtocolMessage::CatchUpPage {
            ballot,
            after,
            through: ExecutionPosition::new(executed.len() as u64).unwrap(),
            entries,
        })
    }

    fn complete(&mut self, i: u8) {
        let entry = self.nodes[usize::from(i)]
            .journal
            .pop_front()
            .expect("an entry");
        let barrier = match entry {
            Entry::Batch(barrier)
                if !self.healing
                    && self.nodes[usize::from(i)].failable.remove(&barrier)
                    && matches!(self.nodes[usize::from(i)].role, Some(Role::Follower(_)))
                    && self.chance("payload-fail", self.knobs.payload_fail) =>
            {
                // Definitely not committed (task-d90, row 20): the batch
                // never happens, and the journal goes on past it.
                let error = coord_core::event::StorageError::DefinitelyNotCommitted;
                let staged = |node: &Node, b: &BarrierId| match &node.role {
                    Some(Role::Follower(f)) => f.ledger().staged_commands(b),
                    _ => Vec::new(),
                };
                let mut failed_with: BTreeMap<CommandId, u32> = BTreeMap::new();
                for c in staged(&self.nodes[usize::from(i)], &barrier) {
                    *failed_with.entry(c).or_default() += 1;
                }
                self.nodes[usize::from(i)].storage.fail(barrier, error);
                self.stats.payload_failures += 1;
                self.note(|| format!("failed node {i} {barrier:?}"));
                self.step_node(
                    i,
                    Event::Storage(StorageEvent::Failed {
                        barrier_id: barrier,
                        error,
                    }),
                );
                // And every batch queued behind it, in order, as
                // `coordd`'s journal fails a group and its queue (#197
                // review): a command's vote batch and then its adoption
                // batch can fail together. What the machine submits while
                // they fail joins the journal after them.
                if self.knobs.fail_queue {
                    let queued = core::mem::take(&mut self.nodes[usize::from(i)].journal);
                    let mut groups = Vec::new();
                    for entry in queued {
                        let Entry::Batch(behind) = entry else {
                            groups.push(entry);
                            continue;
                        };
                        for c in staged(&self.nodes[usize::from(i)], &behind) {
                            *failed_with.entry(c).or_default() += 1;
                        }
                        let node = &mut self.nodes[usize::from(i)];
                        node.failable.remove(&behind);
                        node.storage.fail(behind, error);
                        self.stats.queue_failures += 1;
                        self.note(|| format!("failed node {i} {behind:?} behind it"));
                        self.step_node(
                            i,
                            Event::Storage(StorageEvent::Failed {
                                barrier_id: behind,
                                error,
                            }),
                        );
                    }
                    for entry in groups.into_iter().rev() {
                        self.nodes[usize::from(i)].journal.push_front(entry);
                    }
                    let orders = failed_with.values().filter(|n| **n > 1).count();
                    self.stats.queue_orders += u32::try_from(orders).unwrap_or(u32::MAX);
                }
                return;
            }
            Entry::Batch(barrier) => barrier,
            Entry::Group(through) => {
                // The group is durable, with every entry before it: the
                // machine may count those executions durable (task-d90),
                // as `coordd`'s node reports an established result's
                // position once its group is in the journal.
                let node = &mut self.nodes[usize::from(i)];
                node.durable_executed = node.durable_executed.max(through);
                let position = ExecutionPosition::new(through as u64).unwrap();
                match node.role.as_mut().expect("alive") {
                    Role::Leader(m) => m.executions_durable_through(position),
                    Role::Follower(m) => m.executions_durable_through(position),
                }
                self.note(|| format!("durable node {i} executions through {through}"));
                self.observe(&format!("{i} durable"));
                return;
            }
        };
        // A follower's run of queued batches completes at once, as one
        // journal group does (`Knobs::storage_steps`): up to eight more,
        // stopping at an execution group or a batch the run may fail.
        let mut barriers = vec![barrier];
        if self.knobs.storage_steps
            && matches!(self.nodes[usize::from(i)].role, Some(Role::Follower(_)))
        {
            let more = self.below("storage-step", 9);
            while barriers.len() <= more {
                let node = &mut self.nodes[usize::from(i)];
                match node.journal.front() {
                    Some(Entry::Batch(next)) if !node.failable.contains(next) => {
                        barriers.push(*next);
                        node.journal.pop_front();
                    }
                    _ => break,
                }
            }
        }
        let mut events = Vec::with_capacity(barriers.len());
        for barrier in &barriers {
            let seq = self.nodes[usize::from(i)]
                .storage
                .complete(*barrier)
                .expect("volatile");
            self.note(|| format!("durable node {i} {barrier:?}"));
            let votes = self.nodes[usize::from(i)].votes.remove(barrier);
            for vote in votes.into_iter().flatten() {
                self.count_vote(vote);
            }
            events.push(StorageEvent::JournalDurable {
                barrier_id: *barrier,
                journal_seq: seq,
            });
        }
        if self.nodes[usize::from(i)].journal.is_empty() {
            self.window[usize::from(i)] = false;
            self.nodes[usize::from(i)].payload_window.clear();
        }
        if events.len() == 1 {
            let event = events.pop().expect("one");
            self.step_node(i, Event::Storage(event));
        } else {
            self.step_node_input(i, Input::Storage(events));
        }
        for barrier in barriers {
            self.check_leader_vote(i, barrier);
        }
        self.check_promise(i);
    }

    fn execute(&mut self, i: u8) {
        // `coordd` applies through the same single-writer journal as its
        // protocol batches, so an execution is durable only with every
        // batch queued before it. Without late execution the journal is
        // flushed first and the execution is durable as it is taken; with
        // it, the execution's group joins the journal behind them, and
        // the outcome is taken now (task-d90).
        if !self.knobs.late_execution {
            while !self.nodes[usize::from(i)].journal.is_empty() {
                self.complete(i);
            }
        }
        if !self.executable(i) {
            return;
        }
        let node = &mut self.nodes[usize::from(i)];
        let (c, deps, position, nothing) = match node.role.as_ref().expect("alive") {
            Role::Leader(m) => {
                let c = m.next_executable().expect("executable");
                let record = m.table().record(&c);
                (
                    c,
                    record.map(|r| r.deps.clone()),
                    m.executed_through(),
                    record.is_some_and(coord_consensus::CommandRecord::is_nothing),
                )
            }
            Role::Follower(m) => {
                let c = m.next_executable().expect("executable");
                let record = m.table().record(&c);
                (
                    c,
                    record.map(|r| r.deps.clone()),
                    m.executed_through(),
                    record.is_some_and(coord_consensus::CommandRecord::is_nothing),
                )
            }
        };
        let facts = match node.role.as_ref().expect("alive") {
            Role::Leader(m) => m.table().record(&c).and_then(|r| r.payload),
            Role::Follower(m) => m.table().record(&c).and_then(|r| r.payload),
        };
        let position = position.checked_next().unwrap();
        // Oracle: an execution follows its payload row into the journal
        // (#243 review, rule (b)). `coordd`'s lowering moves the pending
        // payload to the execution's position, and refuses an execution
        // with none: the voter is lost until its state is cleared. So a
        // command whose payload is held executes only with a payload row
        // durable or in a batch submitted before it. (One whose payload is
        // not held is the simulator's: `coordd` waits there for it.)
        let held = match node.role.as_ref().expect("alive") {
            Role::Leader(m) => m.payload(&c).is_some(),
            Role::Follower(m) => m.payload(&c).is_some(),
        };
        let unwritten = held
            && !node
                .storage
                .holds_or_writes(Collection::PayloadV1.id().0, &c.0.0);
        // A nothing executes as the canonical refusal, against no state
        // and with no effect: the commands after it read the key as if
        // it never ran (task-d121).
        let response = if nothing {
            nothing_response(&c)
        } else {
            let effective: Vec<CommandId> = node
                .executed
                .iter()
                .filter(|x| self.executed_as_nothing.get(x) != Some(&true))
                .copied()
                .collect();
            response_of(&effective, &c, |x| self.offers.get(x).map(|o| o.key))
        };
        let outcome = AppliedOutcome {
            position,
            revision: None,
            result_digest: digest_of(&response),
            response: response.clone(),
        };
        let (effects, pulled) = match node.role.as_mut().expect("alive") {
            Role::Leader(m) => (m.applied(c, &outcome), false),
            Role::Follower(m) => {
                let before = m.catch_up_counts().1;
                let effects = m.applied(c, &outcome);
                // A pulled command whose execution disagrees with the
                // donor's stops the voter: here it is an oracle failure.
                if let Some(d) = m.catch_up_divergence() {
                    let d = d.clone();
                    self.fail(&format!("node {i} diverged from its catch-up donor: {d:?}"));
                }
                (effects, m.catch_up_counts().1 > before)
            }
        };
        let effects = match effects {
            Ok(e) => e,
            Err(e) => self.fail(&format!("node {i} could not apply {c:?}: {e:?}")),
        };
        if unwritten {
            self.fail(&format!(
                "node {i} executed {c:?} with its payload held and no payload row durable \
                 or in a batch submitted"
            ));
        }
        if pulled {
            self.stats.caught_up += 1;
        }
        let k = self.nodes[usize::from(i)].executed.len();
        {
            let d = deps.as_deref().map(shorts).unwrap_or_default();
            self.note(|| format!("execute node {i} #{} {} deps[{d}]", k + 1, short(&c)));
        }
        let late = self.knobs.late_execution;
        let node = &mut self.nodes[usize::from(i)];
        node.executed.push(c);
        if late {
            node.journal.push_back(Entry::Group(node.executed.len()));
        } else {
            node.durable_executed = node.executed.len();
        }
        self.stats.executed += 1;
        // Oracle 1: one order.
        match self.order.get(k) {
            Some(expected) if *expected != c => self.fail(&format!(
                "node {i} executed {c:?} at position {} where another executed {expected:?}",
                k + 1
            )),
            Some(_) => {}
            None => {
                self.order.push(c);
                self.executed_anywhere.insert(c);
            }
        }
        // One decision of a command: executed as nothing everywhere, or
        // with its payload everywhere (task-d121).
        match self.executed_as_nothing.get(&c) {
            Some(was) if *was != nothing => self.fail(&format!(
                "node {i} executed {c:?} {} where another executed it {}",
                if nothing {
                    "as nothing"
                } else {
                    "with its payload"
                },
                if *was {
                    "as nothing"
                } else {
                    "with its payload"
                }
            )),
            Some(_) => {}
            None => {
                self.executed_as_nothing.insert(c, nothing);
                self.stats.nothing_executed += u32::from(nothing);
                if nothing && self.stats.gone_on == Some(c) {
                    self.stats.gone_on_nothing = true;
                }
            }
        }
        self.decide_as(c, nothing, || format!("executed by node {i} at {}", k + 1));
        if let Some(facts) = facts
            && *self.executed_under.entry(c).or_insert(facts) != facts
        {
            self.fail(&format!("{} was executed under two facts", short(&c)));
        }
        // Oracle 7 (task-d90): a result is released once its command is
        // executed in memory, and every execution of it anywhere, before
        // a crash or after, gives the same bytes.
        self.compare_released(i, c, response);
        // Oracle 3: the dependencies it was executed with.
        if let Some(deps) = deps {
            self.decide(c, &deps, &format!("executed by node {i} at {}", k + 1));
        }
        self.handle(i, effects);
        self.convert(i);
        self.observe(&format!("{i} execute"));
    }

    /// Note the commands whose payload row `batch` writes at node `i` over
    /// a dependency row durable there without one (row 20): a crash before
    /// the batch is durable restores the record without its payload row.
    fn note_payload_window(&mut self, i: u8, batch: &coord_core::effect::PersistBatch) {
        let payloads = Collection::PayloadV1.id();
        let written: Vec<CommandId> = batch
            .updates
            .iter()
            .filter(|u| u.collection == payloads && u.value.is_some())
            .filter_map(|u| u.key.as_slice().try_into().ok())
            .map(|k: [u8; 32]| CommandId(Digest32(k)))
            .collect();
        if written.is_empty() {
            return;
        }
        let node = &mut self.nodes[usize::from(i)];
        let without = records_without_payload(&node.storage);
        for c in written {
            if without.contains(&c) {
                node.payload_window.insert(c);
                self.stats.payload_windows += 1;
            }
        }
    }

    /// Oracle 9 (task-d90, point 4): a vote that leaves node `i` -- a
    /// fast or slow acknowledgement, or a report entry that names its
    /// payload present -- rests on the command's payload row durable
    /// there. Recovery re-executes a decided command, so a vote counted
    /// toward a decision without one could leave a released command's
    /// payload durable nowhere once every voter crashes.
    ///
    /// A vote for a nothing (task-d121) has no payload to rest on: it
    /// rests on the nothing's dependency row durable there instead.
    fn check_vote_payload(&mut self, i: u8, message: &ProtocolMessage) {
        let nothing = |d: &Digest32| coord_consensus::is_nothing(d);
        let commands: Vec<(CommandId, bool)> = match message {
            ProtocolMessage::FastAck(a) if a.replica == r(i) => {
                vec![(a.command, nothing(&a.admission))]
            }
            ProtocolMessage::SlowAck(a) if a.replica == r(i) => {
                vec![(a.command, nothing(&a.admission))]
            }
            ProtocolMessage::ReportPage(p) => {
                let boot = self.nodes[usize::from(i)].boot;
                if !self.pages_read.insert((i, boot, p.ballot.number, p.page)) {
                    return;
                }
                p.entries
                    .iter()
                    .filter(|e| e.payload_present)
                    .map(|e| (e.command, false))
                    .collect()
            }
            _ => return,
        };
        let storage = &self.nodes[usize::from(i)].storage;
        let held: BTreeSet<CommandId> = payload_rows(storage).into_iter().map(|(c, _)| c).collect();
        let rows: BTreeSet<CommandId> = dependency_rows(storage)
            .into_iter()
            .filter(|(_, r)| r.is_nothing())
            .map(|(c, _)| c)
            .collect();
        if let Some((c, _)) = commands.iter().find(|(c, nothing)| {
            if *nothing {
                !rows.contains(c)
            } else {
                !held.contains(c)
            }
        }) {
            let what = match message {
                ProtocolMessage::ReportPage(_) => "reported the payload of",
                _ => "voted for",
            };
            self.fail(&format!(
                "node {i} {what} {} with no durable payload row",
                short(c)
            ));
        }
        self.stats.votes_checked += commands.len();
    }

    /// The converse of oracle 9 (task-d90, #197 review): a selection
    /// leaves out a pre-acceptance no reporter holds a payload row for,
    /// which rests on every counted vote's voter reporting its payload
    /// present. So nothing the rule leaves out was ever counted in a
    /// quorum, nor learned or executed anywhere, unless a voter executed
    /// it durably.
    fn check_left_out(&mut self, i: u8) {
        let Some(Role::Follower(f)) = &self.nodes[usize::from(i)].role else {
            return;
        };
        let Some(c) = f.campaign_state() else {
            return;
        };
        let Some(d) = c.decision() else {
            return;
        };
        let waited_on: BTreeSet<CommandId> = d
            .entries
            .values()
            .flat_map(|e| e.deps.iter().copied())
            .collect();
        let mut seen: BTreeSet<CommandId> = BTreeSet::new();
        let mut present: BTreeSet<CommandId> = BTreeSet::new();
        let mut accepted: BTreeSet<CommandId> = BTreeSet::new();
        for r in c.reports() {
            for e in &r.entries {
                seen.insert(e.command);
                if e.payload_present {
                    present.insert(e.command);
                }
                if e.phase >= coord_consensus::Phase::Accept {
                    accepted.insert(e.command);
                }
            }
        }
        let left_out: Vec<CommandId> = seen
            .into_iter()
            .filter(|c| {
                !accepted.contains(c)
                    && !present.contains(c)
                    && !waited_on.contains(c)
                    && !d.entries.contains_key(c)
                    && !d.reproposed.contains(c)
            })
            .collect();
        self.stats.left_out += left_out.len();
        // One a voter executed durably is left out rightly: its executors
        // forgot it and leave it out of their reports, and re-proposed it
        // would be executed twice (task-d77). Catch-up serves it.
        let executed_durably = |c: &CommandId| {
            self.nodes
                .iter()
                .any(|n| n.executed[..n.durable_executed].contains(c))
        };
        let decided: Vec<&CommandId> = left_out
            .iter()
            .filter(|c| self.counted.contains(*c) || self.decided.contains_key(*c))
            .collect();
        let exempt = decided.iter().filter(|c| executed_durably(c)).count();
        self.stats.left_out_executed += exempt;
        if let Some(c) = decided.into_iter().find(|c| !executed_durably(c)) {
            let how = self
                .decided
                .get(c)
                .map_or("counted in a quorum".to_owned(), |(_, how)| how.clone());
            self.fail(&format!(
                "node {i}'s selection for {} left out {}, which was decided: {how}",
                bn(&d.ballot),
                short(c)
            ));
        }
    }

    /// Oracle 9 for a leader's own vote: its proposal, which counts once
    /// the proposal's batch is durable (task-d89), rests on a payload row
    /// durable at the leader then.
    fn check_leader_vote(&mut self, i: u8, barrier: BarrierId) {
        let Some(Role::Leader(m)) = &self.nodes[usize::from(i)].role else {
            return;
        };
        // A nothing proposal (task-d121) rests on its dependency row,
        // as a nothing vote does (`check_vote_payload`).
        let proposed: Vec<(CommandId, bool)> = self
            .offers
            .keys()
            .filter_map(|c| {
                m.proposal(c)
                    .filter(|p| p.barrier == barrier)
                    .map(|p| (*c, coord_consensus::is_nothing(&p.admission)))
            })
            .collect();
        if proposed.is_empty() {
            return;
        }
        let storage = &self.nodes[usize::from(i)].storage;
        let held: BTreeSet<CommandId> = payload_rows(storage).into_iter().map(|(c, _)| c).collect();
        let rows: BTreeSet<CommandId> = dependency_rows(storage)
            .into_iter()
            .filter(|(_, r)| r.is_nothing())
            .map(|(c, _)| c)
            .collect();
        if let Some((c, nothing)) = proposed.iter().find(|(c, nothing)| {
            if *nothing {
                !rows.contains(c)
            } else {
                !held.contains(c)
            }
        }) {
            self.fail(&format!(
                "leader {i}'s proposal of {} is durable with no durable {}",
                short(c),
                if *nothing {
                    "nothing row"
                } else {
                    "payload row"
                }
            ));
        }
        self.stats.votes_checked += proposed.len();
    }

    /// Oracle 7 for node `i`'s execution of `c` with `response`.
    fn compare_released(&mut self, i: u8, c: CommandId, response: Vec<u8>) {
        match self.released.get(&c) {
            Some(first) if *first != response => self.fail(&format!(
                "node {i} executed {} to a result other than the one released: \
                 {response:02x?}, released {first:02x?}",
                short(&c)
            )),
            Some(_) => self.stats.compared += 1,
            None => {
                self.stats.released += 1;
                self.released.insert(c, response);
            }
        }
    }

    /// Oracle 2 for node `i`.
    fn check_promise(&mut self, i: u8) {
        let node = &self.nodes[usize::from(i)];
        let Some(row) = promise_row(&node.storage) else {
            return;
        };
        if let Some(before) = node.durable_promise
            && row
                .promised
                .compare_same_epoch(&before)
                .is_some_and(|o| o.is_lt())
        {
            self.fail(&format!(
                "node {i}'s durable promise fell from {before:?} to {:?}",
                row.promised
            ));
        }
        if let Some(out) = node.promised_out
            && row
                .promised
                .compare_same_epoch(&out)
                .is_some_and(|o| o.is_lt())
        {
            self.fail(&format!(
                "node {i}'s durable promise {:?} is below the Promise it published for {out:?}",
                row.promised
            ));
        }
        self.nodes[usize::from(i)].durable_promise = Some(row.promised);
    }

    /// Whether a quorum of the configuration at `ballot` holds durable
    /// promise rows for a later ballot of its epoch, by the protocol's
    /// own order (`Ballot::compare_same_epoch`). A selection bound at
    /// `ballot` then can't have what it proposes accepted by a quorum:
    /// every quorum holds a voter that refuses it. A promise not yet
    /// durable doesn't count (a crash takes it back), and neither does a
    /// destroyed voter's.
    fn superseded(&self, ballot: &Ballot) -> bool {
        let config = quorum(*ballot, self.n);
        let promised = (0..self.n)
            .filter(|v| config.is_voter(&r(*v)))
            // Destroying a voter (`Knobs::holders_gone`) leaves its storage
            // in place, so it is left out here.
            .filter(|v| !self.destroyed.contains(v))
            .filter(|v| {
                promise_row(&self.nodes[usize::from(*v)].storage).is_some_and(|row| {
                    row.promised.compare_same_epoch(ballot) == Some(core::cmp::Ordering::Greater)
                })
            })
            .count();
        promised >= config.slow_size()
    }

    /// Oracle 4, and the rejections drained so they do not pile up.
    fn check_halts(&mut self) {
        for i in 0..self.n {
            let node = &mut self.nodes[usize::from(i)];
            let why = match node.role.as_mut() {
                Some(Role::Follower(f)) => {
                    let rejections = f.take_rejections();
                    // A machine gives a campaign up as `Behind` once, so a
                    // rise in its count is this give-up's (task-d121's C0).
                    let seen = &mut self.behind_undecided_seen[usize::from(i)];
                    let now = f.unreported_drops().behind_undecided;
                    let undecided = now > *seen;
                    *seen = now;
                    let waits = f.report_waits();
                    let seen = &mut self.report_waits_seen[usize::from(i)];
                    self.stats.report_waits +=
                        u32::try_from(waits.saturating_sub(*seen)).unwrap_or(u32::MAX);
                    *seen = waits;
                    let refusals = f.reproposed_commit_dependency_refusals();
                    let seen = &mut self.commit_dependency_refusals_seen[usize::from(i)];
                    self.stats.commit_dependency_refusals +=
                        u32::try_from(refusals.saturating_sub(*seen)).unwrap_or(u32::MAX);
                    *seen = refusals;
                    let kept = f.nothing_kept_by_drop();
                    let seen = &mut self.kept_by_drop_seen[usize::from(i)];
                    self.stats.nothing_kept_by_drop += kept.saturating_sub(*seen);
                    *seen = kept;
                    self.stats.superseded_campaigns += u32::try_from(
                        rejections
                            .iter()
                            .filter(|r| matches!(r, FollowerRejection::CampaignSuperseded { .. }))
                            .count(),
                    )
                    .unwrap_or(u32::MAX);
                    for r in &rejections {
                        if let FollowerRejection::Behind { missing } = r
                            && self.behind_counted[usize::from(i)] != Some(*missing)
                        {
                            self.behind_counted[usize::from(i)] = Some(*missing);
                            self.stats.behind += 1;
                            self.stats.behind_undecided += u32::from(undecided);
                            if !self.executed_anywhere.contains(missing) {
                                self.stats.behind_unexecuted += 1;
                                self.stats.behind_unexecuted_undecided += u32::from(undecided);
                            }
                            self.gave_up.push((*missing, undecided));
                        }
                        if let FollowerRejection::Campaign(RecoveryError::HalfInitialized {
                            ..
                        }) = r
                        {
                            self.stats.half_initialized += 1;
                        }
                    }
                    if let Some(t) = self.trace.as_mut() {
                        for r in &rejections {
                            let text = format!("{r:?}");
                            t.push_back(format!(
                                "{:>5} node {i} rejected {}",
                                self.step,
                                text.chars().take(200).collect::<String>()
                            ));
                        }
                    }
                    let bad = rejections.into_iter().find(|r| {
                        matches!(
                            r,
                            FollowerRejection::RecoveryCycle { .. }
                                | FollowerRejection::IncompatibleAdmission { .. }
                                | FollowerRejection::Campaign(
                                    RecoveryError::IncompatibleAccepted { .. }
                                        | RecoveryError::IncompatibleAdmission { .. }
                                )
                        )
                    });
                    match (bad, f.halted()) {
                        (Some(r), _) => Some(format!("{r:?}")),
                        (None, Some(c)) => Some(format!("halted on {c:?}")),
                        _ => None,
                    }
                }
                Some(Role::Leader(l)) => {
                    let _ = l.take_rejections();
                    l.recovery_cycle().map(|c| format!("recovery cycle {c:?}"))
                }
                None => None,
            };
            if let Some(why) = why {
                self.fail(&format!("node {i} stopped: {why}"));
            }
        }
        for (missing, undecided) in core::mem::take(&mut self.gave_up) {
            self.holders_gone(missing, undecided);
        }
        // A campaign waiting on a command (task-d121's build step): the
        // reports a `Behind` or `HalfInitialized` selection lacks, or,
        // with its selection kept, the payload a re-proposal waits for.
        if self.knobs.holders_gone.is_some() && self.gone_mark.is_none() {
            let waits: Vec<(CommandId, bool)> = self
                .nodes
                .iter()
                .filter_map(|n| match &n.role {
                    Some(Role::Follower(f)) => f.campaign_state(),
                    _ => None,
                })
                .filter_map(|c| c.report_wait().map(|m| (m, c.decision().is_some())))
                .collect();
            for (missing, payload) in waits {
                self.holders_gone_on(missing, payload);
            }
        }
        if self.gone_mark.is_some() && self.leader_index().is_some() {
            self.stats.led_after_gone = true;
        }
    }

    /// `Knobs::holders_gone`, at a campaign given up as `Behind` on
    /// `missing`, `undecided` when its selection dropped a candidate
    /// behind an unreported dependency it doesn't hold decided.
    fn holders_gone(&mut self, missing: CommandId, undecided: bool) {
        let Some(destroy) = self.knobs.holders_gone else {
            return;
        };
        if let Some(on) = self.gone_mark {
            self.stats.behind_after_gone += 1;
            self.stats.behind_after_gone_on_it += u32::from(on == missing);
            self.stats.behind_after_gone_undecided += u32::from(undecided);
            return;
        }
        let _ = destroy;
        self.holders_gone_on(missing, false);
    }

    /// `Knobs::holders_gone`'s moment on `missing`, a command a campaign
    /// gave up on or waits on: `payload` where it waits for the
    /// command's payload, whose holders are the voters holding that.
    fn holders_gone_on(&mut self, missing: CommandId, payload: bool) {
        let Some(destroy) = self.knobs.holders_gone else {
            return;
        };
        if self.gone_mark.is_some()
            || self.executed_anywhere.contains(&missing)
            || self.leader_index().is_some()
        {
            return;
        }
        let holders: Vec<u8> = (0..self.n)
            .filter(|v| {
                if payload {
                    self.holds_payload_anywhere(*v, &missing)
                } else {
                    self.holds_anywhere(*v, &missing)
                }
            })
            .collect();
        if holders.is_empty() || holders.iter().any(|v| self.nodes[usize::from(*v)].alive()) {
            return;
        }
        // Destroyed, the voters left must be a majority.
        let destroy = destroy && 2 * holders.len() < usize::from(self.n);
        self.gone_mark = Some(missing);
        self.stats.gone_on = Some(missing);
        if destroy {
            for v in &holders {
                self.destroyed.insert(*v);
                self.stats.gone |= 1u8 << *v;
            }
        }
        self.note(|| {
            format!(
                "holders of {} gone ({}): {holders:?}",
                short(&missing),
                if destroy { "destroyed" } else { "marked" }
            )
        });
    }

    /// Whether node `v` holds `command`'s payload: in its machine, or in
    /// a durable payload row it would restart with.
    fn holds_payload_anywhere(&self, v: u8, command: &CommandId) -> bool {
        let node = &self.nodes[usize::from(v)];
        let held = match &node.role {
            Some(Role::Leader(m)) => m.payload(command).is_some(),
            Some(Role::Follower(m)) => m.payload(command).is_some(),
            None => false,
        };
        held || payload_rows(&node.storage)
            .iter()
            .any(|(c, _)| c == command)
    }

    /// Whether node `v` holds `command`: in its table, or in a durable
    /// record or payload row it would restart with.
    fn holds_anywhere(&self, v: u8, command: &CommandId) -> bool {
        let storage = &self.nodes[usize::from(v)].storage;
        self.phase(v, command).is_some()
            || dependency_rows(storage).iter().any(|(c, _)| c == command)
            || payload_rows(storage).iter().any(|(c, _)| c == command)
    }

    /// Count the selection that a step of node `i` leaves as a Sync it is
    /// given. One that waits for a payload is made again when more reports
    /// come (`Campaign::made`), and what the new one adds counts too (row
    /// 19's seed 491). Asked at every step: the last one can be made, bound
    /// and won before the budgets are next checked (Astra on #487).
    fn count_selection(&mut self, i: u8) {
        let i = usize::from(i);
        let Some(Role::Follower(f)) = &self.nodes[i].role else {
            return;
        };
        let Some(d) = f.campaign_state().and_then(|c| c.decision()) else {
            return;
        };
        let size = sync_size(d);
        let counted = self.selection_counted[i]
            .filter(|(b, _)| *b == d.ballot)
            .map_or(0, |(_, size)| size);
        if size > counted {
            self.selection_counted[i] = Some((d.ballot, size));
            self.sync_work[i] += size - counted;
        }
        self.sync_entries[i] = self.sync_entries[i].max(sync_entries(d));
    }

    /// Node `i` was given the Sync `d`: its table may hold that many
    /// commands past the capacity.
    fn given_sync(&mut self, i: u8, d: &SyncDecision) {
        let most = &mut self.sync_entries[usize::from(i)];
        *most = (*most).max(sync_entries(d));
    }

    fn crash(&mut self, i: u8) {
        // Every frame travels on its own stream of a connection the crash
        // ends: what was in flight to or from this node is gone with it.
        // (Within a live connection frames are delayed, reordered and
        // lost at will.)
        self.note(|| format!("crash node {i}"));
        // Healing restarts every node; a leader it takes down is no
        // fault of the schedule's.
        if !self.healing && self.leader_index() == Some(i) {
            self.stats.leader_crashes += 1;
        }
        self.net.retain(|m| m.from != i && m.to != i);
        self.held.retain(|m| m.from != i && m.to != i);
        self.window[usize::from(i)] = false;
        self.fold_paths(i);
        self.donor_of[usize::from(i)] = None;
        self.donors_lost[usize::from(i)] = 0;
        let node = &mut self.nodes[usize::from(i)];
        node.role = None;
        node.journal.clear();
        node.payload_window.clear();
        node.failable.clear();
        node.votes.clear();
        node.stamps.clear();
        node.fenced = None;
        node.storage.crash();
        // What its materializer executed past its durable groups is gone
        // with the journal (task-d90).
        let lost = node.executed.len() - node.durable_executed;
        node.executed.truncate(node.durable_executed);
        self.stats.executions_lost += lost;
        if lost > 0 {
            self.note(|| format!("node {i} lost {lost} executions"));
        }
        self.stats.crashes += 1;
        self.check_promise(i);
        if let Some(t) = self.model_trace.as_mut() {
            t.crash(self.step, i);
        }
    }

    /// Restart every node a fence left with an execution group lost
    /// (task-d124), as `coordd`'s replica restarts from its journal.
    fn owed_restarts(&mut self) {
        for i in core::mem::take(&mut self.restart_owed) {
            if self.nodes[usize::from(i)].alive() {
                self.crash(i);
                self.restart(i);
                self.note(|| format!("node {i} restarted: an execution group lost"));
            }
        }
    }

    /// Restart node `i` from its durable rows, as `coordd` does.
    fn restart(&mut self, i: u8) {
        if self.destroyed.contains(&i) {
            return;
        }
        if self.gone_mark.is_some() {
            self.stats.boots_after_gone += 1;
        }
        let n = self.n;
        let node = &mut self.nodes[usize::from(i)];
        let promise = promise_row(&node.storage);
        let active = promise.as_ref().map_or(ballot(0, 0), |p| {
            if p.synced
                .compare_same_epoch(&ballot(0, 0))
                .is_some_and(|o| o.is_gt())
            {
                p.synced
            } else {
                ballot(0, 0)
            }
        });
        let syncs: Vec<(Ballot, SyncDecision)> = sync_rows(&node.storage)
            .into_iter()
            .map(|d| (d.ballot, d))
            .collect();
        self.sync_work[usize::from(i)] = syncs.iter().map(|(_, d)| sync_size(d)).sum();
        // The table reloads the rows earlier recovery work wrote, and a
        // Sync row may have gone since: the most this node was ever given
        // stands.
        let rows = syncs
            .iter()
            .map(|(_, d)| sync_entries(d))
            .max()
            .unwrap_or(0);
        let most = &mut self.sync_entries[usize::from(i)];
        *most = (*most).max(rows);
        self.booted_at[usize::from(i)] = self.step;
        self.probed[usize::from(i)] = false;
        self.probe_pages[usize::from(i)] = None;
        self.asked_at[usize::from(i)] = None;
        self.unanswered[usize::from(i)] = 0;
        let executed = ExecutionPosition::new(node.executed.len() as u64).unwrap();
        if self.knobs.payload_crash > 0 {
            self.stats.restored_without_payload += records_without_payload(&node.storage).len();
        }
        let mut f = Follower::recover_with_syncs(
            FollowerConfig {
                identity: identity(i, n),
                genesis: ballot(0, 0),
                quorum: quorum(active, n),
                frontend: FRONTEND,
                capacity: self.knobs.capacity,
            },
            promise,
            None,
            dependency_rows(&node.storage),
            payload_rows(&node.storage),
            syncs,
            executed,
        )
        .restore_execution(executed, node.executed.iter().copied())
        .restore_payloads(payload_rows(&node.storage));
        f.set_learning(LearningMode::Full);
        f.set_selection_rules(rules(&self.knobs));
        f.set_report_wait(report_wait_on() && !self.knobs.no_report_wait);
        // Restored from rows, its executions are the journal's (task-d90).
        if self.knobs.late_execution && !self.knobs.count_in_memory {
            f.track_execution_durability();
        }
        node.boot = node.boot.wrapping_add(1).max(1);
        let boot = node.boot;
        node.role = Some(Role::Follower(f));
        self.behind_counted[usize::from(i)] = None;
        self.behind_undecided_seen[usize::from(i)] = 0;
        self.report_waits_seen[usize::from(i)] = 0;
        self.commit_dependency_refusals_seen[usize::from(i)] = 0;
        self.held_for_execution_seen[usize::from(i)] = 0;
        self.kept_by_drop_seen[usize::from(i)] = 0;
        self.report_wait_timers[usize::from(i)] = None;
        self.note(|| format!("restart node {i} at {}", bn(&active)));
        self.step_node(i, boot_event(boot));
        if let Some(t) = self.model_trace.as_mut() {
            t.boot(self.step, i);
        }
    }

    fn campaign(&mut self, i: u8) {
        self.highest_ballot += 1;
        self.stats.campaigns += 1;
        let b = ballot(self.highest_ballot, i);
        self.note(|| format!("campaign node {i} {}", bn(&b)));
        self.campaign_at[usize::from(i)] = self.step;
        // Whatever was held back arrives from here on: messages of the
        // ballots before this one.
        self.net.append(&mut self.held);
        let effects = match self.nodes[usize::from(i)].role.as_mut() {
            Some(Role::Follower(f)) => f.campaign(b),
            _ => return,
        };
        self.handle(i, effects);
        self.convert(i);
        // `coordd`'s voter fences its store at the ballot it campaigns at
        // (`Voter::campaign`).
        self.fence(i);
    }

    /// The periodic work of `coordd`'s timers: the leader re-sends what
    /// voters have not voted on and its commit frontier (task-d09, the one
    /// way a follower learns since task-d74), a follower asks its leader for payloads
    /// it lacks, a campaign asks for the report pages that have not
    /// arrived (task-d28), and one that holds work it does not execute
    /// asks for the leader's executed history (task-d08's pacer).
    fn timers(&mut self) {
        for i in 0..self.n {
            let executable = self.executable(i);
            let at = self.nodes[usize::from(i)].executed.len();
            let donor = self.catch_up_donor(i);
            let effects = match self.nodes[usize::from(i)].role.as_mut() {
                Some(Role::Leader(l)) => {
                    let mut effects = l.resend_unvoted(coord_consensus::RESEND_PER_VOTER);
                    effects.extend(l.announce_committed());
                    effects
                }
                Some(Role::Follower(f)) => {
                    let leader = f.quorum().leader();
                    // A campaign waiting for the reports it hasn't read
                    // (task-d120) waits this many passes, each asking
                    // again, and is then given up if still refused.
                    let node = usize::from(i);
                    let mut effects = match (f.report_wait(), self.report_wait_timers[node]) {
                        (Some((b, _)), Some((seen, passes))) if seen == b => {
                            if passes >= REPORT_WAIT_TIMERS {
                                self.report_wait_timers[node] = None;
                                f.end_report_wait()
                            } else {
                                self.report_wait_timers[node] = Some((b, passes + 1));
                                Vec::new()
                            }
                        }
                        (Some((b, _)), _) => {
                            self.report_wait_timers[node] = Some((b, 1));
                            Vec::new()
                        }
                        (None, _) => {
                            self.report_wait_timers[node] = None;
                            Vec::new()
                        }
                    };
                    effects.extend(f.request_report_pages());
                    if !f.missing_payloads().is_empty() {
                        effects.extend(f.request_payloads(leader));
                    }
                    // `coordd`'s pacer (task-d08): a voter that holds work
                    // it cannot execute asks, and so does one that has not
                    // had a page since it started, whatever it holds,
                    // until every voter has been asked (#98); the leader
                    // first, then the other voters in turn.
                    let k = usize::from(i);
                    let pages = f.catch_up_counts().0;
                    if !self.probed[k]
                        && (f.catching_up() || self.probe_pages[k].is_some_and(|p| p != pages))
                    {
                        self.probed[k] = true;
                    }
                    let holds = f.holds_unexecuted() || !self.probed[k];
                    if self.catch_up && !executable && holds && !f.catching_up() {
                        if self.asked_at[k] == Some(at) {
                            self.unanswered[k] += 1;
                        } else {
                            self.unanswered[k] = 0;
                        }
                        self.asked_at[k] = Some(at);
                        if f.holds_unexecuted() {
                            self.probed[k] = true;
                        } else {
                            self.probe_pages[k].get_or_insert(pages);
                            if self.unanswered[k] + 1 >= 2 + usize::from(self.n) - 1 {
                                self.probed[k] = true;
                            }
                        }
                        effects.extend(f.request_catch_up(r(donor)));
                    }
                    effects
                }
                None => Vec::new(),
            };
            let replaced = self.stats.replaced;
            self.handle(i, effects);
            self.stats.replaced_at_timer += self.stats.replaced - replaced;
            self.convert(i);
        }
    }

    /// The leader and a voter behind it that it serves catch-up pages
    /// to (row 24), and whether the voter has taken a page of the
    /// leader's it has not installed; otherwise a page of the leader's
    /// with commands is on its way to the voter.
    fn serving(&self) -> Option<(u8, u8, bool)> {
        let l = self.leader_index()?;
        for v in (0..self.n).filter(|v| *v != l) {
            let Some(Role::Follower(f)) = &self.nodes[usize::from(v)].role else {
                continue;
            };
            // Twice in a row at most: the third donor lives to send its
            // Sync, so the voter can move to its ballot.
            if self.donors_lost[usize::from(v)] >= 2 {
                continue;
            }
            if self.donor_of[usize::from(v)] == Some(l) && f.catching_up() {
                return Some((l, v, true));
            }
            let in_flight = self.net.iter().any(|m| {
                m.from == l
                    && m.to == v
                    && matches!(
                        ProtocolMessage::decode(&m.frame),
                        Ok(ProtocolMessage::CatchUpPage { entries, .. }) if !entries.is_empty()
                    )
            });
            if in_flight {
                return Some((l, v, false));
            }
        }
        None
    }

    /// A voter that executed as far as any live node has caught up: the
    /// donors it lost before no longer count toward a run (row 24).
    fn caught_up_again(&mut self) {
        let most = self
            .nodes
            .iter()
            .filter(|n| n.alive())
            .map(|n| n.executed.len())
            .max()
            .unwrap_or(0);
        for (k, node) in self.nodes.iter().enumerate() {
            if node.alive() && node.executed.len() >= most {
                self.donors_lost[k] = 0;
            }
        }
    }

    /// Add node `i`'s catch-up stops to the run's, before its machine is
    /// replaced (task-d106 step 0's counts).
    fn fold_paths(&mut self, i: u8) {
        if let Some(Role::Follower(f)) = &self.nodes[usize::from(i)].role {
            let paths = f.catch_up_paths();
            self.stats.stopped_ballot += paths.stopped_ballot;
            self.stats.stopped_stale += paths.stopped_stale;
            self.stats.stopped_undecided += paths.stopped_undecided;
            self.stats.asked_ahead += paths.asked_ahead;
            self.stats.taken_ahead += paths.taken_ahead;
            let passes = f.learn_passes();
            self.stats.storage_passes_skipped += passes.skipped_storage;
            self.stats.storage_passes_skipped_campaigning += passes.skipped_storage_campaigning;
            self.stats.storage_passes_skipped_window += passes.skipped_storage_window;
            let drops = f.unreported_drops();
            self.stats.unreported_drops += drops.undecided;
            self.stats.bound_unreported += drops.bound_decided;
            self.stats.bound_unreported_undecided += drops.bound_undecided;
        }
    }

    /// Whom node `i`'s pacer asks next: the leader for its first two
    /// asks at one frontier, then the other voters in turn.
    fn catch_up_donor(&self, i: u8) -> u8 {
        let leader = match &self.nodes[usize::from(i)].role {
            Some(Role::Follower(f)) => f.quorum().leader().0[0],
            _ => return i,
        };
        let unanswered = self.unanswered[usize::from(i)];
        if unanswered < 2 && leader != i {
            return leader;
        }
        let others: Vec<u8> = (0..self.n).filter(|v| *v != i).collect();
        others[(unanswered.saturating_sub(2)) % others.len()]
    }

    fn executable(&self, i: u8) -> bool {
        match &self.nodes[usize::from(i)].role {
            Some(Role::Leader(m)) => m.next_executable().is_some(),
            Some(Role::Follower(m)) => m.next_executable().is_some(),
            None => false,
        }
    }

    fn run(&mut self) -> Stats {
        let majority = usize::from(self.n) / 2 + 1;
        for step in 0..self.knobs.steps {
            self.step = step;
            self.due_admissions();
            self.owed_restarts();
            if self.chance("admit", self.knobs.admit) {
                self.admit_next();
            }
            // A leader's turn ends: its fresh proposals leave, one frame
            // to each follower (task-d102). Drawn only in the runs that
            // set it, so every other run's draws are as they were.
            if self.knobs.frames > 0 {
                for i in 0..self.n {
                    let queued = matches!(
                        &self.nodes[usize::from(i)].role,
                        Some(Role::Leader(l)) if l.frames_queued()
                    );
                    if queued && self.chance("cut", self.knobs.frames) {
                        let effects = match self.nodes[usize::from(i)].role.as_mut() {
                            Some(Role::Leader(l)) => l.cut_frames(),
                            _ => Vec::new(),
                        };
                        self.handle(i, effects);
                    }
                }
            }
            if self.chance("collector-crash", self.knobs.collector_crash) {
                // What the collector counted is gone; what reached the
                // voters is not.
                self.note(|| "collector restarts".to_owned());
                self.stats.collector_restarts += 1;
                self.shadow.clear();
                self.submitted.clear();
            }
            let alive: Vec<u8> = (0..self.n)
                .filter(|i| self.nodes[usize::from(*i)].alive())
                .collect();
            let dead: Vec<u8> = (0..self.n)
                .filter(|i| !self.nodes[usize::from(*i)].alive())
                .collect();
            if self.partition.is_some_and(|(_, until)| step >= until) {
                let (p, _) = self.partition.take().expect("checked");
                self.note(|| format!("node {p} joined again"));
            }
            // task-d98's faults, each while the leader holds a proposal
            // it sent early whose batch is not durable. Drawn only in the
            // rows that set them, so every other row's draws are as they
            // were.
            let in_window = self.leader_index().filter(|l| self.window[usize::from(*l)]);
            if self.knobs.execution_lag > 0 && step % LAG_SPELL == 0 {
                self.lagging = Some(self.below("lagging", usize::from(self.n)) as u8);
            }
            // task-d90's crash of every voter, drawn only in the rows that
            // set it and only at a cut, so every other row's draws are as
            // they were.
            let cuts = if self.knobs.total_crash > 0 {
                self.cuts()
            } else {
                [false; 3]
            };
            if cuts.iter().any(|c| *c)
                && !alive.is_empty()
                && self.chance("total-crash", self.knobs.total_crash)
            {
                self.stats.total_crashes += 1;
                self.stats.cut_decided += u32::from(cuts[0]);
                self.stats.cut_released += u32::from(cuts[1]);
                self.stats.cut_durable += u32::from(cuts[2]);
                self.note(|| format!("every voter crashes at cuts {cuts:?}"));
                for i in alive.iter().copied() {
                    self.crash(i);
                }
            } else if self.knobs.payload_crash > 0
                && alive.len() > majority
                && let Some(f) = alive
                    .iter()
                    .copied()
                    .find(|i| !self.nodes[usize::from(*i)].payload_window.is_empty())
                && self.chance("payload-crash", self.knobs.payload_crash)
            {
                // Between a follower's payload batch and the vote that
                // waits on it (task-d90, point 4).
                self.stats.payload_crashes += 1;
                self.note(|| format!("node {f} crashes writing a payload row"));
                self.crash(f);
            } else if self.knobs.gate_crash > 0
                && alive.len() > majority
                && let Some(l) = self.gate_open()
                && self.chance("gate-crash", self.knobs.gate_crash)
            {
                // task-d89's window (task-d90's acceptance).
                self.stats.gate_crashes += 1;
                self.note(|| format!("leader {l} crashes in the gate's window"));
                self.crash(l);
            } else if self.knobs.window_crash > 0
                && let Some(l) = in_window
                && alive.len() > majority
                && self.chance("window-crash", self.knobs.window_crash)
            {
                self.stats.window_crashes += 1;
                self.crash(l);
            } else if self.knobs.window_depose > 0
                && let Some(l) = in_window
                && self.partition.is_none()
                && self.chance("window-depose", self.knobs.window_depose)
            {
                // Cut off: what was in flight to or from it is lost, and
                // a follower that can no longer hear it campaigns.
                self.stats.window_deposes += 1;
                let until = step + 40 + self.below("partition-length", 200) as u32;
                self.note(|| format!("node {l} cut off until {until}"));
                self.partition = Some((l, until));
                self.net.retain(|m| m.from != l && m.to != l);
                let followers: Vec<u8> = alive
                    .iter()
                    .copied()
                    .filter(|i| *i != l)
                    .filter(|i| matches!(self.nodes[usize::from(*i)].role, Some(Role::Follower(_))))
                    .collect();
                if !followers.is_empty() {
                    let who = followers[self.below("depose-candidate", followers.len())];
                    self.campaign(who);
                }
            } else if self.knobs.donor_crash > 0
                && alive.len() > majority
                && let Some((l, v, taken)) = self.serving()
                && self.chance("donor-crash", self.knobs.donor_crash)
            {
                // The donor of a voter behind it, with a page of its own
                // in flight to the voter or taken there (row 24).
                self.stats.donor_crashes += 1;
                self.stats.donor_crashes_taken += u32::from(taken);
                let k = usize::from(v);
                self.stats.donor_crashes_again += u32::from(self.donors_lost[k] > 0);
                self.donors_lost[k] += 1;
                self.note(|| format!("leader {l} crashes serving node {v} (taken {taken})"));
                self.crash(l);
            } else if alive.len() > majority && self.chance("crash", self.knobs.crash) {
                let candidates: Vec<u8> = alive
                    .iter()
                    .copied()
                    .filter(|i| self.campaigning(*i))
                    .collect();
                let victim = if self.knobs.crash_candidate && !candidates.is_empty() {
                    candidates[self.below("candidate-victim", candidates.len())]
                } else if self.knobs.crash_leader
                    && let Some(l) = self.leader_index()
                {
                    l
                } else {
                    alive[self.below("victim", alive.len())]
                };
                self.crash(victim);
            } else if !dead.is_empty() && self.chance("restart", self.knobs.restart) {
                let back = dead[self.below("back", dead.len())];
                self.restart(back);
            } else if self.chance("campaign", self.knobs.campaign)
                || (self.leader_index().is_none() && self.chance("leaderless", 20_000))
            {
                let followers: Vec<u8> = alive
                    .iter()
                    .copied()
                    .filter(|i| matches!(self.nodes[usize::from(*i)].role, Some(Role::Follower(_))))
                    .collect();
                if !followers.is_empty() {
                    let who = followers[self.below("candidate", followers.len())];
                    self.campaign(who);
                }
            } else if self.chance("timers", 30_000) {
                self.timers();
            } else {
                self.work();
            }
            if self.knobs.donor_crash > 0 {
                self.caught_up_again();
            }
            self.check_halts();
            self.check_budgets();
            self.check_forgetting();
        }
        self.heal();
        self.check_released();
        for i in 0..self.n {
            self.fold_paths(i);
        }
        // A selection bound past a dropped possible-fast candidate whose
        // dependencies reach a command no report holds and its candidate
        // doesn't hold decided (task-d119). In the ways task-d119's note
        // names, the selection's entries name such a command, and it is
        // refused as `Behind`; the counting walk doesn't follow a record
        // a Sync demoted (seed 2490, kept). A journal that goes on past a
        // failed batch reaches one more way: a vote survives naming a
        // command whose own batch failed at the only voter that held it,
        // so no voter ever held that command durably (row 21, seed 10,
        // three voters, kept with `fail_queue` off). `coordd`'s journal
        // fails such a vote with that batch (#197 review), so the count
        // fails the run only where the journal does that too.
        let past_failed_batches = self.knobs.payload_fail > 0 && !self.knobs.fail_queue;
        if self.stats.bound_unreported_undecided > 0 && !past_failed_batches {
            self.fail(&format!(
                "{} selections bound past a dropped candidate whose dependencies reach a \
                 command no report holds and the candidate doesn't hold decided",
                self.stats.bound_unreported_undecided
            ));
        }
        self.stats.unreported_drop_runs = u32::from(self.stats.unreported_drops > 0);
        self.stats.ballots = self.highest_ballot;
        self.stats.gate_windows = self.gate_seen.len();
        let mut decisions = 0xcbf2_9ce4_8422_2325;
        for (i, node) in self.nodes.iter().enumerate() {
            decisions = fold(decisions, &(i as u64).to_be_bytes());
            for c in &node.executed {
                decisions = fold(decisions, &c.0.0);
            }
        }
        for (c, (deps, _)) in &self.decided {
            decisions = fold(decisions, &c.0.0);
            for d in deps {
                decisions = fold(decisions, &d.0.0);
            }
        }
        self.stats.decisions = decisions;
        if let Some(t) = self.model_trace.as_mut() {
            t.end(&self.stats, &self.faults);
        }
        self.stats
    }

    /// The leader, while it has counted a fast quorum over a proposal of
    /// its own whose batch is not durable (task-d89's window).
    fn gate_open(&mut self) -> Option<u8> {
        let l = self.leader_index()?;
        let Some(Role::Leader(m)) = &self.nodes[usize::from(l)].role else {
            return None;
        };
        let open: Vec<CommandId> = self
            .offers
            .keys()
            .filter(|c| {
                m.proposal(c).is_some_and(|p| !p.durable)
                    && m.votes(c).is_some_and(|v| v.learned().is_some())
            })
            .copied()
            .collect();
        if open.is_empty() {
            return None;
        }
        self.gate_seen.extend(open);
        Some(l)
    }

    /// The cuts the domain is at, of task-d90's three (crash tests at
    /// every cut): a command the frontend learned that no voter has
    /// executed; a result released whose group no voter holds durable;
    /// and an execution durable at one live voter and not at another.
    fn cuts(&self) -> [bool; 3] {
        let executed_nowhere = self
            .learned
            .iter()
            .any(|c| self.nodes.iter().all(|n| !n.executed.contains(c)));
        let durable_nowhere = self.nodes.iter().any(|n| {
            n.executed[n.durable_executed..].iter().any(|c| {
                self.nodes
                    .iter()
                    .all(|m| !m.executed[..m.durable_executed].contains(c))
            })
        });
        let live: Vec<usize> = self
            .nodes
            .iter()
            .filter(|n| n.alive())
            .map(|n| n.durable_executed)
            .collect();
        let uneven = live.iter().max() != live.iter().min();
        [executed_nowhere, durable_nowhere, uneven]
    }

    /// Oracle 8 (task-d90, point 2): a voter forgets a command only once
    /// its execution is durable there. A forgotten command is refused and
    /// left out of the voter's reports on the ground that its effects are
    /// in the voter's durable state; one whose group a crash can still
    /// take back is not.
    fn check_forgetting(&mut self) {
        for i in 0..self.n {
            let node = &self.nodes[usize::from(i)];
            let undurable = &node.executed[node.durable_executed..];
            self.stats.peak_undurable = self.stats.peak_undurable.max(undurable.len());
            let table = match &node.role {
                Some(Role::Leader(l)) => l.table(),
                Some(Role::Follower(f)) => f.table(),
                None => continue,
            };
            if let Some(c) = undurable.iter().find(|c| table.forgotten(c)) {
                let c = *c;
                self.fail(&format!(
                    "node {i} forgot {} before its execution was durable \
                     ({} of {} executions durable)",
                    short(&c),
                    node.durable_executed,
                    node.executed.len()
                ));
            }
        }
    }

    /// Oracle 7 once healed (task-d90): every voter's execution of every
    /// released command, read again from its order, gives the released
    /// bytes. A command executed as nothing reads as the canonical refusal
    /// and is not in the order the commands after it read (task-d121).
    fn check_released(&mut self) {
        for i in 0..self.n {
            let executed = self.nodes[usize::from(i)].executed.clone();
            let mut effective: Vec<CommandId> = Vec::with_capacity(executed.len());
            for (k, c) in executed.iter().enumerate() {
                let response = if self.executed_as_nothing.get(c) == Some(&true) {
                    nothing_response(c)
                } else {
                    let response =
                        response_of(&effective, c, |x| self.offers.get(x).map(|o| o.key));
                    effective.push(*c);
                    response
                };
                if self.released.get(c).is_some_and(|r| *r != response) {
                    self.fail(&format!(
                        "after healing node {i} holds {} at {} with a result other than \
                         the one released",
                        short(c),
                        k + 1
                    ));
                }
            }
        }
    }

    /// One unit of ordinary work: a delivery, a journal completion or an
    /// execution.
    fn work(&mut self) {
        let journals: Vec<u8> = (0..self.n)
            .filter(|i| !self.nodes[usize::from(*i)].journal.is_empty())
            .collect();
        let runnable: Vec<u8> = (0..self.n).filter(|i| self.executable(*i)).collect();
        let kinds = [
            !self.net.is_empty(),
            !journals.is_empty(),
            !runnable.is_empty(),
        ];
        let choices: Vec<usize> = (0..3).filter(|k| kinds[*k]).collect();
        if !choices.is_empty() {
            match choices[self.below("work", choices.len())] {
                0 => self.deliver(),
                1 => {
                    let i = journals[self.below("journal", journals.len())];
                    // An execution group put off (task-d90): the journal
                    // completes in order, so what is behind it waits too. Or a
                    // leader's journal that lags its followers' (task-d98).
                    if (self.knobs.execution_lag > 0
                        && self.lagging == Some(i)
                        && matches!(
                            self.nodes[usize::from(i)].journal.front(),
                            Some(Entry::Group(_))
                        )
                        && self.chance("execution-lag", self.knobs.execution_lag))
                        || (self.knobs.leader_journal_lag > 0
                            && self.leader_index() == Some(i)
                            && self.chance("leader-journal-lag", self.knobs.leader_journal_lag))
                    {
                        return;
                    }
                    self.complete(i);
                }
                _ => {
                    let i = runnable[self.below("run", runnable.len())];
                    // A pulled window's execution put off (row 24): the
                    // next window starts only once it has run, so a Sync
                    // of a later ballot can be installed in between.
                    if self.knobs.catch_up_lag > 0
                        && matches!(
                            &self.nodes[usize::from(i)].role,
                            Some(Role::Follower(f)) if f.catching_up()
                        )
                        && self.chance("catch-up-lag", self.knobs.catch_up_lag)
                    {
                        return;
                    }
                    self.execute(i);
                }
            }
        }
    }

    /// Each node's role, for a report: `L` leads, `l` holds the leader
    /// role without leading, `C` campaigns, `F` follows, `-` is down; with
    /// its promised ballot's number and table size.
    fn roles(&self) -> String {
        (0..self.n)
            .map(|i| match &self.nodes[usize::from(i)].role {
                Some(Role::Leader(l)) => format!(
                    "{}b{}t{}",
                    if l.is_leading() { "L" } else { "l" },
                    l.config_quorum().ballot().number,
                    l.table().len()
                ),
                Some(Role::Follower(f)) => format!(
                    "{}b{}t{}",
                    if self.campaigning(i) { "C" } else { "F" },
                    f.quorum().ballot().number,
                    f.table().len()
                ),
                None => "-".to_owned(),
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn holds(&self, i: u8, command: &CommandId) -> bool {
        match &self.nodes[usize::from(i)].role {
            Some(Role::Leader(l)) => l.table().record(command).is_some(),
            Some(Role::Follower(f)) => f.table().record(command).is_some(),
            None => false,
        }
    }

    fn phase(&self, i: u8, command: &CommandId) -> Option<coord_consensus::Phase> {
        match &self.nodes[usize::from(i)].role {
            Some(Role::Leader(l)) => l.table().phase_of(command),
            Some(Role::Follower(f)) => f.table().phase_of(command),
            None => None,
        }
    }

    fn table_len(&self, i: u8) -> usize {
        match &self.nodes[usize::from(i)].role {
            Some(Role::Leader(l)) => l.table().len(),
            Some(Role::Follower(f)) => f.table().len(),
            None => 0,
        }
    }

    fn campaigning(&self, i: u8) -> bool {
        matches!(
            &self.nodes[usize::from(i)].role,
            Some(Role::Follower(f)) if f.campaign_state().is_some() && f.won().is_none()
        )
    }

    /// Oracle 5: every limit of the resource contract the machines hold
    /// (design Section 13.1), at its peak.
    fn check_budgets(&mut self) {
        let n = usize::from(self.n);
        let majority = n / 2 + 1;
        let capacity = self.knobs.capacity;
        // A report's pages: its live records and its retirement window,
        // at most one page past what they take (task-d28).
        let report_pages = (2 * capacity).div_ceil(coord_consensus::MAX_PAGE_ENTRIES) + 1;
        // The ledger, payloads, votes and bindings: the live and recently
        // retired commands. A sweep keeps the live table and the
        // retirement window, two tables, and after one that kept no more
        // than that the next is due once they pass four (task-d110: due
        // once what was added and executed since passes half of what it
        // kept, which a ledger past four tables has). The peak is those
        // four, the live table and the retirement window, six tables in
        // all. A voter behind keeps more live records than a table, holds
        // up to half again what its last sweep kept, and comes back under
        // as it executes them; no row here takes a voter that far behind.
        let kept = 6 * capacity;
        for i in 0..self.n {
            let node = &self.nodes[usize::from(i)];
            let Some(role) = node.role.as_ref() else {
                continue;
            };
            let (table, ledger, bindings) = match role {
                Role::Leader(l) => (l.table(), l.ledger().len(), l.bindings_held()),
                Role::Follower(f) => (f.table(), f.ledger().len(), f.bindings_held()),
            };
            let mut over = Vec::new();
            let records = table.len();
            // Admitted work stops an eighth short of the capacity; recovery
            // work (a Sync's entries, a candidate's selection, pulled
            // commands) may pass it, bounded by the largest Sync and the
            // largest catch-up page this node was given, and a command
            // whose turn has come by one record (task-d71); nothing
            // executed is kept past it (task-d24, design Section 13.1).
            let (sync, pulled) = (
                self.sync_entries[usize::from(i)],
                self.pulled_entries[usize::from(i)],
            );
            if records > capacity + sync + pulled + 1 {
                let mut phases: BTreeMap<String, usize> = BTreeMap::new();
                for (_, r) in table.records() {
                    *phases.entry(format!("{:?}", r.phase)).or_default() += 1;
                }
                let placeholders = records - phases.values().sum::<usize>();
                let kind = matches!(role, Role::Leader(_));
                over.push(format!(
                    "{records} table records, capacity {capacity}, largest Sync {sync}, \
                     largest catch-up page {pulled}, leader {kind}: {phases:?}, \
                     {placeholders} placeholders"
                ));
            }
            let tombstones = table.tombstones().len();
            if tombstones > capacity + KEYS {
                over.push(format!("{tombstones} tombstones"));
            }
            if ledger > kept {
                over.push(format!("{ledger} ledger records"));
            }
            if bindings > kept {
                over.push(format!("{bindings} retry-key bindings"));
            }
            let mut held = 0;
            let mut examinations_pct = 0;
            if let Role::Follower(f) = role {
                held = f.held().len();
                if held > coord_consensus::HELD_PROPOSAL_SLACK * capacity {
                    over.push(format!("{held} held proposals"));
                }
                if let Some(c) = f.campaign_state() {
                    if c.pages_held() > n * report_pages {
                        over.push(format!("{} candidate report pages", c.pages_held()));
                    }
                    // Once a majority could be complete, then once per
                    // report that completes and once per payload or
                    // execution the selection may have waited on.
                    if c.assemblies() > (n - majority + 1) as u64 + c.supply_moves() {
                        over.push(format!(
                            "{} report assemblies, {} supplies",
                            c.assemblies(),
                            c.supply_moves()
                        ));
                    }
                }
                let served =
                    f.report_pages_held() - f.campaign_state().map_or(0, |c| c.pages_held());
                if served > report_pages {
                    over.push(format!("{served} served report pages"));
                }
                // Installing a Sync examines an entry once per change to
                // what it waits on: linear in its entries and edges
                // (task-d26). A candidate's own selection is installed as
                // one. What a replica carries into a Sync it was given,
                // the commits it holds that the Sync leaves out (task-d80),
                // is installed with it (`count_selection`).
                let work = self.sync_work[usize::from(i)] + f.sync_carried();
                let examinations = f.sync_examinations();
                if examinations > 4 * work {
                    over.push(format!(
                        "{examinations} Sync examinations for {work} entries and edges"
                    ));
                }
                examinations_pct = (examinations * 100).checked_div(work).unwrap_or(0);
            }
            let s = &mut self.stats;
            s.peak_records = s.peak_records.max(records);
            s.peak_ledger = s.peak_ledger.max(ledger);
            s.peak_bindings = s.peak_bindings.max(bindings);
            s.peak_held = s.peak_held.max(held);
            s.peak_examinations_pct = s.peak_examinations_pct.max(examinations_pct);
            if !over.is_empty() {
                self.fail(&format!("node {i} over its budget: {}", over.join("; ")));
            }
        }
    }

    /// Whether `command` has an answer its collector can give, as
    /// `coordd`'s does: it learned the decision, or the entry is one only
    /// the durable record answers and the record of the node that hosts
    /// the collector holds it. An entry becomes one when the collector
    /// asks for it again, or a voter refuses it as `Forgotten` or bound to
    /// another command (`Collector::half_established`, task-d22), and
    /// `coordd` then settles it from its own node's executed rows
    /// (`settle_from_record`), or as a conflict when that node's record
    /// binds the key to the other command and executed it
    /// (`settle_conflict_from_record`). What the simulator knows some
    /// other node executed is not an answer.
    fn settled(&self, command: &CommandId) -> bool {
        // Answered as refused, decided as nothing (task-d121).
        if self.learned.contains(command)
            || self.answered.contains(command)
            || self.refused_as_nothing.contains_key(command)
        {
            return true;
        }
        if !self.answered_from_record(command) {
            return false;
        }
        let host = &self.nodes[usize::from(self.offers[command].host)];
        host.executed.contains(command)
            || self
                .refused_for
                .get(command)
                .is_some_and(|bound| host.executed.contains(bound))
    }

    /// Whether `command` is an entry only the durable record answers,
    /// which [`Self::settled`] reads from its host's executed rows: its
    /// collector asked for it again, or a voter refused it as `Forgotten`
    /// or bound to another command. [`Self::healed_but`] excuses no
    /// other command for its host being behind (Gemini on #338).
    fn answered_from_record(&self, command: &CommandId) -> bool {
        self.reoffered.contains(command)
            || self.forgotten.contains(command)
            || self.refused_for.contains_key(command)
    }

    fn unsettled(&self) -> Vec<CommandId> {
        // A destroyed voter's own clients are gone with it.
        self.offers
            .iter()
            .filter(|(_, o)| !self.destroyed.contains(&o.host))
            .map(|(c, _)| c)
            .filter(|c| !self.settled(c))
            .copied()
            .collect()
    }

    /// Every admitted command settled, every decision the frontend
    /// learned, a voter counted or acknowledged at COMMIT, a leader
    /// released or a voter executed is in the one order, and every voter
    /// executed as far as the others and has nothing left it could
    /// execute. A decision learned from a durable majority that the next
    /// selection dropped would otherwise pass as settled, and so would
    /// one no frontend learned whose submitter was destroyed (Astra on
    /// #336).
    fn healed(&self) -> bool {
        self.healed_but(&[])
    }

    /// [`Self::healed`], with the voters in `stopped` left behind where
    /// they are: each may have executed less than the order, and of its
    /// own clients' commands, those its settling waits on at or after its
    /// stop in the order may stay unsettled. Every other voter still
    /// executes the whole order, and every other command settles.
    ///
    /// A command's settling waits on what [`Self::settled`] reads from its
    /// host's executed rows, once only the record answers it
    /// ([`Self::answered_from_record`]): the command itself, or, for a retry refused
    /// as bound to another command, that command. The retry is often in
    /// no order at all, the command its key is bound to having taken its
    /// place (Astra on #337: row 14, three voters, seed 5).
    fn healed_but(&self, stopped: &[u8]) -> bool {
        let behind = |c: &CommandId, host: u8| {
            self.order
                .iter()
                .position(|x| x == c)
                .is_some_and(|at| at >= self.nodes[usize::from(host)].executed.len())
        };
        let blocked = |c: &CommandId| {
            let host = self.offers[c].host;
            stopped.contains(&host)
                && self.answered_from_record(c)
                && (behind(c, host)
                    || self
                        .refused_for
                        .get(c)
                        .is_some_and(|bound| behind(bound, host)))
        };
        self.leader_index().is_some()
            && (0..self.n)
                .filter(|i| !self.destroyed.contains(i))
                .all(|i| {
                    let executed = self.nodes[usize::from(i)].executed.len();
                    (executed == self.order.len() || stopped.contains(&i)) && !self.executable(i)
                })
            && self.learned.is_subset(&self.executed_anywhere)
            && self
                .decided
                .keys()
                .chain(self.decided_as.keys())
                .all(|c| self.executed_anywhere.contains(c))
            && self.unsettled().iter().all(blocked)
    }

    /// The voters stopped where [`Knobs::forget_everywhere`] means a
    /// voter behind to stop, once a whole heal's budget has run and the
    /// domain has not healed: each is behind the order, the next command
    /// of the order is one every donor withholds the record of, so no
    /// page can bring it, as a `coordd` voter stops below a restore's
    /// boundary, and it executed nothing in the last [`HEAL_STALL`]
    /// rounds (`last_moved`, by round). Empty unless the domain is
    /// healed but for them ([`Self::healed_but`]).
    ///
    /// Kept seed 27 (row 10, three voters) passed only while its
    /// schedule left no voter behind such a command. With the donor
    /// sending no empty page (Astra on #336), node 0 ends the heal at 38
    /// of 60, before a command both donors withhold. Judged at the first
    /// round that looked healed but for a stop, it was at 29 of 51 with
    /// frames in flight and went on past that command (Astra on #337), so
    /// the heal is driven to its budget first.
    fn stopped_at_withheld(&self, last_moved: &[u32]) -> Vec<u8> {
        if !self.knobs.forget_everywhere {
            return Vec::new();
        }
        let stopped: Vec<u8> = (0..self.n)
            .filter(|i| !self.destroyed.contains(i))
            .filter(|i| self.nodes[usize::from(*i)].executed.len() < self.order.len())
            .collect();
        let at_withheld = stopped.iter().all(|&i| {
            let next = self.nodes[usize::from(i)].executed.len();
            self.order.get(next).is_some_and(|c| self.withholds(i, c))
                && last_moved[usize::from(i)] + HEAL_STALL <= HEAL_BUDGET
        });
        if stopped.is_empty() || !at_withheld || !self.healed_but(&stopped) {
            return Vec::new();
        }
        stopped
    }

    /// Oracle 6: stop the faults and admission, and give the domain a
    /// budget of steps to settle everything it admitted.
    fn heal(&mut self) {
        self.healing = true;
        self.faults = self.stats;
        self.partition = None;
        self.note(|| "faults stop".to_owned());
        self.net.append(&mut self.held);
        self.retries.clear();
        self.owed_to_leader.clear();
        // Every node restarts, the live ones too: what the domain settles
        // from here it settles from durable rows, as after a restart of
        // the whole domain, not from volatile tables and journal writes a
        // restart would discard.
        for i in 0..self.n {
            if self.nodes[usize::from(i)].alive() {
                self.crash(i);
            }
            self.restart(i);
        }
        if self.knobs.lose_ahead {
            self.lose_the_voter_ahead();
        }
        let start = self.step + 1;
        self.heal_start = start;
        // The round each voter last executed in (`stopped_at_withheld`).
        let mut last_moved = vec![0u32; usize::from(self.n)];
        for k in 0..HEAL_BUDGET {
            self.step = start + k;
            self.owed_restarts();
            // `Knobs::holders_gone`: every live voter restarts again, and
            // each boot may campaign afresh.
            if self.gone_mark.is_some() && k > 0 && k % (HEAL_BUDGET / (GONE_BOOTS + 1)) == 0 {
                for i in 0..self.n {
                    if self.nodes[usize::from(i)].alive() {
                        self.crash(i);
                        self.restart(i);
                    }
                }
            }
            let before: Vec<usize> = self.nodes.iter().map(|n| n.executed.len()).collect();
            self.heal_round(k);
            for (i, n) in self.nodes.iter().enumerate() {
                if n.executed.len() != before[i] {
                    last_moved[i] = k + 1;
                }
            }
            if self.healed() {
                self.stats.healed = true;
                self.stats.heal_steps = k;
                self.stats.conflicts = self
                    .offers
                    .keys()
                    .filter(|c| !self.learned.contains(c) && !self.executed_anywhere.contains(c))
                    .count();
                if self.gone_mark.is_some() || self.knobs.lose_ahead {
                    self.probe(start + k + 1);
                }
                return;
            }
        }
        // Without catch-up a voter left behind has no way to heal, and the
        // domain was never meant to: task-d08's pacer is how it does. The
        // run still holds every safety and budget oracle up to here, which
        // is what the sweep without catch-up is for (task-d71).
        if !self.catch_up {
            return;
        }
        // With its holders destroyed the domain isn't meant to heal
        // without task-d121's rule: the run reads what it did instead
        // (`Knobs::holders_gone`). With the rule, the voters left must.
        if !self.destroyed.is_empty() && !rules(&self.knobs).decide_nothing {
            return;
        }
        let stopped = self.stopped_at_withheld(&last_moved);
        if !stopped.is_empty() {
            self.stats.withheld_stops = stopped.len() as u32;
            self.note(|| format!("stopped at a withheld record: {stopped:?}"));
            return;
        }
        let unsettled = self.unsettled();
        let executed: Vec<usize> = self.nodes.iter().map(|n| n.executed.len()).collect();
        let phases: Vec<String> = unsettled
            .iter()
            .take(4)
            .map(|c| {
                let at: Vec<String> = (0..self.n)
                    .map(|i| format!("{:?}", self.phase(i, c)))
                    .collect();
                format!("{} {}", short(c), at.join("/"))
            })
            .collect();
        let lost: Vec<CommandId> = self
            .decided
            .keys()
            .filter(|c| !self.executed_anywhere.contains(c))
            .copied()
            .collect();
        self.fail(&format!(
            "not healed {HEAL_BUDGET} rounds after the faults stopped: roles {}, \
             executed {executed:?} of {}, {} unsettled [{}]; phases {}; \
             {} decided and never executed [{}]",
            self.roles(),
            self.order.len(),
            unsettled.len(),
            shorts(&unsettled),
            phases.join(", "),
            lost.len(),
            shorts(&lost)
        ));
    }

    /// [`Knobs::lose_ahead`]: lose the voter that executed furthest, and
    /// after it by the same order as many as leave a majority. It
    /// campaigns first, and only its `NewLeader`s arrive.
    fn lose_the_voter_ahead(&mut self) {
        let mut by_executed: Vec<u8> = (0..self.n).collect();
        by_executed.sort_by_key(|i| core::cmp::Reverse(self.nodes[usize::from(*i)].executed.len()));
        let lost: Vec<u8> = by_executed[..usize::from(self.n - 1) / 2].to_vec();
        let ahead = lost[0];
        for &i in &lost[1..] {
            self.crash(i);
            self.destroyed.insert(i);
        }
        self.campaign(ahead);
        self.complete_all();
        for msg in core::mem::take(&mut self.net) {
            if msg.from == ahead
                && matches!(
                    ProtocolMessage::decode(&msg.frame),
                    Ok(ProtocolMessage::NewLeader { .. })
                )
            {
                self.deliver_msg(msg);
            }
        }
        self.complete_all();
        let promised = self.nodes[usize::from(ahead)].promised();
        let far = self.nodes[usize::from(ahead)].executed.len();
        self.stats.left_behind_a_lost_voter = (0..self.n)
            .map(|i| &self.nodes[usize::from(i)])
            .filter(|n| n.alive() && n.promised() == promised && n.executed.len() < far)
            .count() as u32;
        self.crash(ahead);
        self.destroyed.insert(ahead);
        self.note(|| format!("lost for good: {lost:?}"));
    }

    /// Every journal completes what it was handed.
    fn complete_all(&mut self) {
        for i in 0..self.n {
            while !self.nodes[usize::from(i)].journal.is_empty() {
                self.complete(i);
            }
        }
    }

    /// Round `k` of the heal: the collector presents again what has not
    /// settled, timers fire and elections are made, what is in flight
    /// arrives in the order sent, and every journal completes and every
    /// node executes what it can.
    fn heal_round(&mut self, k: u32) {
        if k.is_multiple_of(OFFER_EVERY) && self.leader_index().is_some() {
            self.offer_unsettled();
        }
        if k.is_multiple_of(TIMER_EVERY) {
            self.timers();
        }
        self.heal_election();
        // One round: what is in flight arrives, in the order sent.
        for msg in core::mem::take(&mut self.net) {
            if self.lose_page(&msg) {
                continue;
            }
            self.deliver_msg(msg);
            self.check_halts();
        }
        for i in 0..self.n {
            while !self.nodes[usize::from(i)].journal.is_empty() {
                self.complete(i);
            }
            while self.executable(i) {
                self.execute(i);
            }
        }
        self.check_halts();
        self.check_budgets();
    }

    /// Task-d121's acceptance, once a run with a mark has healed: a
    /// command a client submits now, at every voter left, commits at each
    /// of them within the heal's budget, and not as nothing. The heal
    /// settles only what was admitted before the faults stopped; this is
    /// the domain taking new work once the holder is gone.
    fn probe(&mut self, from: u32) {
        let at: Vec<u8> = (0..self.n)
            .filter(|i| !self.destroyed.contains(i))
            .collect();
        self.admitted += 1;
        let c = self.admit(self.admitted, 1, 0, &at);
        for k in 0..HEAL_BUDGET {
            self.step = from + k;
            self.owed_restarts();
            self.heal_round(k);
            if at
                .iter()
                .all(|&i| self.nodes[usize::from(i)].executed.contains(&c))
            {
                if self.executed_as_nothing.get(&c) == Some(&true) {
                    self.fail(&format!(
                        "{}, submitted after the heal, executed as nothing",
                        short(&c)
                    ));
                }
                self.stats.probe_rounds = Some(k);
                return;
            }
        }
        let executed: Vec<bool> = at
            .iter()
            .map(|&i| self.nodes[usize::from(i)].executed.contains(&c))
            .collect();
        self.fail(&format!(
            "{}, submitted after the heal, did not commit at every voter left \
             {HEAL_BUDGET} rounds later: roles {}, executed at {at:?}: {executed:?}",
            short(&c),
            self.roles()
        ));
    }

    /// Whether a report page is lost while healing: each voter's first
    /// page of its report to each campaign, once (`heal_page_loss`). The
    /// faults have stopped otherwise, so a campaign that did not ask for
    /// a lost page again (task-d28) is one the ceiling catches.
    fn lose_page(&mut self, msg: &Msg) -> bool {
        if !self.knobs.heal_page_loss {
            return false;
        }
        let Ok(ProtocolMessage::ReportPage(p)) = ProtocolMessage::decode(&msg.frame) else {
            return false;
        };
        if p.page != 0
            || !self
                .pages_lost
                .insert((msg.from, msg.to, p.ballot.number, p.page))
        {
            return false;
        }
        let (f, t, b) = (msg.from, msg.to, bn(&p.ballot));
        self.note(|| format!("lose {f}->{t} report page 0 for {b}"));
        true
    }

    /// The collector presents what has not settled again, to every node
    /// (design Section 5.5, O1).
    fn offer_unsettled(&mut self) {
        let all: Vec<u8> = (0..self.n).collect();
        for c in self.unsettled() {
            self.reoffered.insert(c);
            let o = self.offers[&c];
            self.admit(o.seq, o.key, o.variant, &all);
        }
    }

    /// Whether voter `i` has a leader, as `coordd`'s election decides
    /// it: it leads, or holds the leader role on its way to leading; or
    /// the ballot it promised names another voter that is up, and has
    /// synchronized here or is still within the ceiling to; or it is
    /// campaigning and its campaign is within the ceiling.
    fn led(&mut self, i: u8) -> bool {
        let now = self.step;
        let k = usize::from(i);
        match &self.nodes[k].role {
            Some(Role::Leader(_)) => true,
            Some(Role::Follower(f)) => {
                let promised = f.ballots().promised();
                if promised.leader == r(i) {
                    return f.campaign_state().is_some()
                        && now - self.campaign_at[k].max(self.heal_start) < CEILING;
                }
                if !self.nodes[usize::from(promised.leader.0[0])].alive() {
                    return false;
                }
                if f.quorum().ballot() == promised {
                    self.unsynced[k] = None;
                    return true;
                }
                let since = match self.unsynced[k] {
                    Some((b, since)) if b == promised => since,
                    _ => {
                        self.unsynced[k] = Some((promised, now));
                        now
                    }
                };
                now - since < CEILING
            }
            None => false,
        }
    }

    /// Elections once the faults stop, as `coordd` makes them: a voter
    /// without a leader campaigns after its patience, jittered, and waits
    /// twice as long after each campaign that did not produce one, up to
    /// the ceiling.
    ///
    /// And task-d28's property: a campaign whose promises a majority
    /// still holds, none of them restarted since, completes in its own
    /// ballot within the ceiling. A lost report page is asked for again.
    fn heal_election(&mut self) {
        let now = self.step;
        let majority = usize::from(self.n) / 2 + 1;
        for i in 0..self.n {
            let k = usize::from(i);
            let Some(Role::Follower(f)) = &self.nodes[k].role else {
                continue;
            };
            let Some(c) = f.campaign_state() else {
                continue;
            };
            let live = f.won().is_none()
                && c.promised().len() >= majority
                && c.promised().iter().all(|p| {
                    let v = usize::from(p.0[0]);
                    self.booted_at[v] <= self.campaign_at[k]
                        && match &self.nodes[v].role {
                            Some(Role::Leader(l)) => l.ballots().promised() == c.ballot(),
                            Some(Role::Follower(g)) => g.ballots().promised() == c.ballot(),
                            None => false,
                        }
                });
            // A campaign from before the faults stopped is timed from
            // when they did.
            if live && now - self.campaign_at[k].max(self.heal_start) >= CEILING {
                let b = c.ballot();
                let missing = c.missing_pages();
                self.fail(&format!(
                    "node {i}'s campaign for {} held by a majority did not complete in \
                     {CEILING} rounds; pages missing {missing:?}",
                    bn(&b)
                ));
            }
        }
        for i in 0..self.n {
            let k = usize::from(i);
            if !self.nodes[k].alive() {
                continue;
            }
            if self.led(i) {
                self.leaderless_since[k] = None;
                self.backoff[k] = PATIENCE;
                continue;
            }
            let since = *self.leaderless_since[k].get_or_insert(now);
            if now - since < self.backoff[k] + u32::from(i) {
                continue;
            }
            if matches!(self.nodes[k].role, Some(Role::Follower(_))) {
                self.backoff[k] = (self.backoff[k] * 2).min(CEILING);
                self.leaderless_since[k] = Some(now);
                self.campaign(i);
            }
        }
    }
}

/// The entries and edges a Sync gives a follower to install.
/// The commands a Sync puts in a table: its entries and its re-proposals.
fn sync_entries(d: &SyncDecision) -> usize {
    d.entries.len() + d.reproposed.len()
}

fn sync_size(d: &SyncDecision) -> u64 {
    d.entries
        .values()
        .map(|e| 1 + e.deps.len() as u64)
        .sum::<u64>()
        + d.reproposed.len() as u64
}

/// The model's view of a run (task-d135): one JSON line for each
/// transition that changed what the model sees, naming the nodes it
/// changed, then the run's fault and heal counters. `scripts/ci/sim_trace.py`
/// checks it against `spec/tla`'s model.
struct ModelTrace {
    out: std::io::BufWriter<std::fs::File>,
    last: Vec<Option<serde_json::Value>>,
}

impl ModelTrace {
    /// The trace of this run when `PROTOCOL_SIM_MODEL_TRACE` names a file:
    /// `{row}`, `{voters}` and `{seed}` in the name are replaced.
    fn from_env(n: u8, knobs: &Knobs, seed: u64) -> Option<ModelTrace> {
        let name = std::env::var("PROTOCOL_SIM_MODEL_TRACE").ok()?;
        let name = name
            .replace("{row}", &knobs.row.to_string())
            .replace("{voters}", &n.to_string())
            .replace("{seed}", &seed.to_string());
        let mut out = std::io::BufWriter::new(std::fs::File::create(name).unwrap());
        let head = serde_json::json!({
            "row": knobs.row,
            "voters": n,
            "seed": seed,
            "fence": format!("{:?}", knobs.fence),
            "rules": format!("{:?}", rules(knobs)),
            "decide_nothing": rules(knobs).decide_nothing,
            "capacity": knobs.capacity,
            "early": knobs.early,
            "catch_up": std::env::var_os("PROTOCOL_SIM_NO_CATCH_UP").is_none(),
        });
        writeln!(out, "{head}").unwrap();
        Some(ModelTrace {
            out,
            last: vec![None; usize::from(n)],
        })
    }

    fn write(&mut self, step: u32, label: &str, views: Vec<Option<serde_json::Value>>) {
        let mut changed = serde_json::Map::new();
        for (i, mut view) in views.into_iter().enumerate() {
            if let Some(v) = view.as_mut()
                && v["y"].is_null()
            {
                v["y"] = self.last[i]
                    .as_ref()
                    .map_or_else(|| serde_json::json!([0, 0]), |l| l["y"].clone());
            }
            if view.is_some() && view != self.last[i] {
                changed.insert(i.to_string(), view.clone().unwrap());
                self.last[i] = view;
            }
        }
        if !changed.is_empty() {
            let line = serde_json::json!({"s": step, "e": label, "n": changed});
            writeln!(self.out, "{line}").unwrap();
        }
    }

    /// A crash: what the node held in memory is gone, and its restart
    /// writes what it came back with.
    fn crash(&mut self, step: u32, i: u8) {
        let line = serde_json::json!({"s": step, "e": format!("{i} crash"), "n": {}});
        writeln!(self.out, "{line}").unwrap();
    }

    /// The restart after a crash, once its boot is written: the trace
    /// pairs each crash with its own boot, whether or not the boot changed
    /// what the model sees (Astra on #441, round 2).
    fn boot(&mut self, step: u32, i: u8) {
        let line = serde_json::json!({"s": step, "e": format!("{i} boot"), "n": {}});
        writeln!(self.out, "{line}").unwrap();
    }

    /// The run's counters, and as the faults stopped (`faults`): healing
    /// restarts every node, so a crash or campaign counted at the end
    /// need not be a fault of the row (Astra on #456).
    fn end(&mut self, stats: &Stats, faults: &Stats) {
        let line = serde_json::json!({"end": {
            "crashes": stats.crashes,
            "leader_crashes": stats.leader_crashes,
            "total_crashes": stats.total_crashes,
            "campaigns": stats.campaigns,
            "ballots": stats.ballots,
            "catch_up_pages": stats.catch_up_pages,
            "caught_up": stats.caught_up,
            "executions_lost": stats.executions_lost,
            "executed": stats.executed,
            "learned": stats.learned,
            "heal_steps": stats.heal_steps,
            "healed": stats.healed,
            "stats": format!("{stats:?}"),
            "faults": format!("{faults:?}"),
        }});
        writeln!(self.out, "{line}").unwrap();
        self.out.flush().unwrap();
    }
}

/// A command's identity as a model trace names it: its digest's first
/// eight bytes.
fn model_id(c: &CommandId) -> String {
    c.0.0[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// A ballot as a trace names it: its number and its leader.
fn wire_ballot(b: &Ballot) -> [u64; 2] {
    [b.number, u64::from(b.leader.0[0])]
}

/// An input's kind, for a trace line.
fn input_label(input: &Input) -> String {
    let Input::Event(event) = input else {
        return "Storage".to_owned();
    };
    if let Event::Peer(m) = event
        && let Ok(message) = ProtocolMessage::decode(m.frame())
    {
        let text = describe(&message);
        return text.split(' ').take(2).collect::<Vec<_>>().join(" ");
    }
    let text = format!("{event:?}");
    let words: Vec<&str> = text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .take(2)
        .collect();
    words.join(" ")
}

/// Trace lines kept: `PROTOCOL_SIM_TRACE_LINES`, or 4,000.
fn trace_lines() -> usize {
    std::env::var("PROTOCOL_SIM_TRACE_LINES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4_000)
}

fn short(c: &CommandId) -> String {
    format!("{:02x}{:02x}", c.0.0[0], c.0.0[1])
}

fn shorts(cs: &[CommandId]) -> String {
    cs.iter().map(short).collect::<Vec<_>>().join(",")
}

fn bn(b: &Ballot) -> String {
    format!("b{}/{}", b.number, b.leader.0[0])
}

fn describe(m: &ProtocolMessage) -> String {
    match m {
        ProtocolMessage::Proposal(a) => format!(
            "Proposal {} {} deps[{}] seq{:?} path {:02x}{:02x}",
            bn(&a.ballot),
            short(&a.command),
            shorts(&a.deps),
            a.seqnum,
            a.path.0[0],
            a.path.0[1]
        ),
        ProtocolMessage::RelayedProposal { vote: a, .. } => format!(
            "RelayedProposal {} {} deps[{}] seq{:?} path {:02x}{:02x}",
            bn(&a.ballot),
            short(&a.command),
            shorts(&a.deps),
            a.seqnum,
            a.path.0[0],
            a.path.0[1]
        ),
        ProtocolMessage::ProposalFrame {
            ballot, proposals, ..
        } => format!(
            "ProposalFrame {} [{}]",
            bn(ballot),
            proposals
                .iter()
                .map(|p| format!(
                    "{} deps[{}] seq{}{}",
                    short(&p.command),
                    shorts(&p.deps),
                    p.seqnum,
                    if p.payload.is_some() { " +payload" } else { "" }
                ))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ProtocolMessage::FastAck(a) => format!(
            "FastAck {} {} from {} deps[{}] path {:02x}{:02x}",
            bn(&a.ballot),
            short(&a.command),
            a.replica.0[0],
            shorts(&a.deps),
            a.path.0[0],
            a.path.0[1]
        ),
        ProtocolMessage::SlowAck(a) => format!(
            "SlowAck {} {} from {}",
            bn(&a.ballot),
            short(&a.command),
            a.replica.0[0]
        ),
        ProtocolMessage::LeaderReply {
            ballot,
            command,
            deps,
            ..
        } => format!(
            "LeaderReply {} {} deps[{}]",
            bn(ballot),
            short(command),
            shorts(deps)
        ),
        ProtocolMessage::Sync(d) => format!(
            "Sync {} src {} entries[{}] repro[{}]",
            bn(&d.ballot),
            bn(&d.source_ballot),
            d.entries
                .values()
                .map(|e| format!("{}:{:?}<{}>", short(&e.command), e.phase, shorts(&e.deps)))
                .collect::<Vec<_>>()
                .join(" "),
            d.reproposed.iter().map(short).collect::<Vec<_>>().join(",")
        ),
        ProtocolMessage::ReportPage(p) => format!(
            "ReportPage from {} for {} synced {} page {}/{} [{}]",
            p.replica.0[0],
            bn(&p.ballot),
            bn(&p.committed_ballot),
            p.page,
            p.total,
            p.entries
                .iter()
                .map(|e| format!("{}:{:?}<{}>", short(&e.command), e.phase, shorts(&e.deps)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        ProtocolMessage::CatchUpPage {
            ballot,
            after,
            through,
            entries,
        } => format!(
            "CatchUpPage {} after {} through {} [{}]",
            bn(ballot),
            after.get(),
            through.get(),
            entries
                .iter()
                .map(|e| short(&e.command))
                .collect::<Vec<_>>()
                .join(",")
        ),
        ProtocolMessage::CatchUpRequest { ballot, after } => {
            format!("CatchUpRequest {} after {}", bn(ballot), after.get())
        }
        other => {
            let t = format!("{other:?}");
            t.chars().take(120).collect()
        }
    }
}

/// The commands `storage` holds a dependency row of without a payload
/// row (row 20). A Sync's entries are left out: one restored without a
/// record of its own comes back as a placeholder, which nothing votes on.
fn records_without_payload(storage: &StorageModel) -> BTreeSet<CommandId> {
    let held: BTreeSet<CommandId> = payload_rows(storage).into_iter().map(|(c, _)| c).collect();
    dependency_rows(storage)
        .into_iter()
        .map(|(c, _)| c)
        .filter(|c| !held.contains(c))
        .collect()
}

/// Whether `batch` writes a command's payload row and a dependency row
/// (row 20's failable batches).
fn writes_payload_and_row(batch: &coord_core::effect::PersistBatch) -> bool {
    let payloads = Collection::PayloadV1.id();
    batch
        .updates
        .iter()
        .any(|u| u.collection == payloads && u.value.is_some())
        && batch
            .updates
            .iter()
            .any(|u| row_of(u.collection.0, &u.key, DEPENDENCY_TAG).is_some() && u.value.is_some())
}

/// The response a node's materializer gives `c` executed after
/// `executed` (oracle 7, task-d90): its position, the command, the
/// command before it on its key and how many came before it there, as a
/// put's revision and previous value would say. It is a function of the
/// order alone, as a result is of the decided commands, so a voter that
/// executes `c` anywhere else in its order gives other bytes.
fn response_of(
    executed: &[CommandId],
    c: &CommandId,
    key_of: impl Fn(&CommandId) -> Option<u8>,
) -> Vec<u8> {
    let key = key_of(c);
    let same: Vec<&CommandId> = executed.iter().filter(|x| key_of(x) == key).collect();
    let mut response = Vec::with_capacity(81);
    response.extend_from_slice(&(executed.len() as u64 + 1).to_be_bytes());
    response.extend_from_slice(&c.0.0);
    response.extend_from_slice(&same.last().map_or([0; 32], |p| p.0.0));
    response.extend_from_slice(&(same.len() as u64).to_be_bytes());
    response.push(key.unwrap_or(0xff));
    response
}

/// What a command decided as nothing executes as at every voter: no
/// effect, the same bytes everywhere (task-d121).
fn nothing_response(c: &CommandId) -> Vec<u8> {
    let mut response = Vec::with_capacity(46);
    response.extend_from_slice(b"decided-nothing:");
    response.extend_from_slice(&c.0.0);
    response
}

/// A result digest of `response`: four lanes of [`fold`].
fn digest_of(response: &[u8]) -> Digest32 {
    let mut out = [0u8; 32];
    for (lane, chunk) in out.chunks_mut(8).enumerate() {
        let h = fold(0xcbf2_9ce4_8422_2325 ^ lane as u64, response);
        chunk.copy_from_slice(&h.to_be_bytes());
    }
    Digest32(out)
}

fn boot_event(boot: u8) -> Event {
    Event::Boot {
        boot_id: BootId([boot; 16]),
        incarnation: ReplicaIncarnation::new(1).unwrap(),
    }
}

/// The command that a row of `protocol_v1` is of, if `key` is that of a row
/// under `tag`: `rows::DEPENDENCY_TAG` or `rows::PROPOSAL_TAG`.
fn row_of(collection: u16, key: &[u8], tag: u8) -> Option<CommandId> {
    let named = collection == Collection::ProtocolV1.id().0 && key.len() == 41 && key[8] == tag;
    named.then(|| CommandId(Digest32(key[9..].try_into().unwrap())))
}

fn dependency_rows(storage: &StorageModel) -> Vec<(CommandId, CommandRecord)> {
    storage
        .durable_rows()
        .into_iter()
        .filter_map(|(c, k, v)| {
            let command = row_of(c, &k, DEPENDENCY_TAG)?;
            Some((command, decode_dependency(&v).unwrap()))
        })
        .collect()
}

fn promise_row(storage: &StorageModel) -> Option<coord_consensus::PromiseRecordV1> {
    storage
        .durable_rows()
        .into_iter()
        .find(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 9)
        .map(|(_, _, v)| decode_promise(&v).unwrap())
}

fn sync_rows(storage: &StorageModel) -> Vec<SyncDecision> {
    storage
        .durable_rows()
        .into_iter()
        .filter(|(c, k, _)| *c == Collection::ProtocolV1.id().0 && k.len() == 33 && k[8] == 0x03)
        .map(|(_, _, v)| decode_sync(&v).unwrap().decision)
        .collect()
}

fn payload_rows(storage: &StorageModel) -> Vec<(CommandId, coord_consensus::PayloadRecordV1)> {
    storage
        .durable_rows()
        .into_iter()
        .filter(|(c, _, _)| *c == Collection::PayloadV1.id().0)
        .map(|(_, k, v)| {
            (
                CommandId(Digest32(k[..].try_into().unwrap())),
                decode_payload(&v).unwrap(),
            )
        })
        .collect()
}

/// Run one scenario for one seed; `Err` carries the oracle's (or the
/// machine's) panic message.
///
/// `catch_up` sets catch-up as it says rather than as the environment
/// does: a kept seed found without it is replayed without it. And
/// `peer_ack_loss` sets the loss of acknowledgements to followers as it
/// says rather than as the row and the environment do: a kept seed found
/// under that loss is replayed under it (task-d78). `early` runs the row
/// with task-d98's early proposals and their faults (`Knobs::with_early`),
/// as rows 1 and 2 also run.
fn run_kept(
    n: u8,
    row: u8,
    seed: u64,
    catch_up: Option<bool>,
    peer_ack_loss: Option<u32>,
    early: bool,
    fail_queue: Option<bool>,
) -> Result<Stats, String> {
    run_knobs(
        n,
        kept_knobs(row, early, peer_ack_loss, fail_queue),
        seed,
        catch_up,
    )
}

/// `row`'s knobs, with early proposals, the loss of acknowledgements to
/// followers and the failed queue as [`run_kept`] says.
fn kept_knobs(row: u8, early: bool, peer_ack_loss: Option<u32>, fail_queue: Option<bool>) -> Knobs {
    let mut knobs = row_knobs(row);
    if early {
        knobs = knobs.with_early();
    }
    if let Some(loss) = peer_ack_loss {
        knobs.peer_ack_loss = loss;
    }
    if let Some(on) = fail_queue {
        knobs.fail_queue = on;
    }
    knobs
}

thread_local! {
    /// Runs on this thread whose panic is caught and said with its seed
    /// ([`quietly`]).
    static QUIET: Cell<u32> = const { Cell::new(0) };
    /// Where the last panic on this thread inside such a run was raised,
    /// as `file:line`: the hook's location borrows from the panic, so it
    /// is kept as text.
    static WHERE: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Run `f` with its panic caught and the hook's output for it left out:
/// the caller says the failure, with its seed.
///
/// Tests run side by side in one process, and the panic hook is the
/// process's. Each test used to put a silent hook in for its runs and
/// the one it took back after, so one test's silent hook could be in
/// place when another's assertion failed, and its message was lost
/// (`relayed_rows` on sweep run 43661328636). Two tests that swapped
/// it at once could also leave the silent hook in for the rest of the
/// process. Now one hook is put in, once, and it holds back only a
/// panic raised on a thread inside this call; any other goes to the
/// hook it replaced.
fn quietly<T>(f: impl FnOnce() -> T) -> std::thread::Result<T> {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if QUIET.with(Cell::get) == 0 {
                previous(info);
            } else {
                let at = info
                    .location()
                    .map(|l| format!("{}:{}", l.file(), l.line()));
                WHERE.with(|w| *w.borrow_mut() = at);
            }
        }));
    });
    QUIET.with(|q| q.set(q.get() + 1));
    WHERE.with(|w| *w.borrow_mut() = None);
    let outcome = catch_unwind(AssertUnwindSafe(f));
    QUIET.with(|q| q.set(q.get() - 1));
    outcome
}

/// A caught panic's message, and where it was raised.
fn panic_text(e: &(dyn std::any::Any + Send)) -> String {
    let text = e
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| e.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    match WHERE.with(|w| w.borrow().clone()) {
        Some(at) => format!("{text} (at {at})"),
        None => text,
    }
}

/// Fail with every failing run, each said with its row, size and seed.
/// Each is also printed on its own line first, so a long list stays
/// readable in the test's output.
fn assert_none_failed(failures: &[String]) {
    for f in failures {
        eprintln!("FAILED {f}");
    }
    assert!(
        failures.is_empty(),
        "{} failing seeds:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// One run with `knobs`, its panic caught and said with its seed.
fn run_knobs(n: u8, knobs: Knobs, seed: u64, catch_up: Option<bool>) -> Result<Stats, String> {
    run_knobs_keeping(n, knobs, seed, catch_up).map_err(|failed| failed.0)
}

/// [`run_knobs`], keeping a failed run's stats as they stood when it
/// failed (task-d121's C1, from #324's review): the mark, whether it led
/// after it and its `Behind` give-ups are counted as the run goes, so a
/// run the oracle fails after the mark still says what followed it. The
/// stats the run sums only at its end (`unreported_drop_runs`, `ballots`,
/// `decisions` and the like) stay as they were when it failed.
fn run_knobs_keeping(
    n: u8,
    knobs: Knobs,
    seed: u64,
    catch_up: Option<bool>,
) -> Result<Stats, Box<(String, Stats)>> {
    let row = knobs.row;
    let early = if knobs.early {
        " with early proposals"
    } else {
        ""
    };
    let mut sim = None;
    let outcome = quietly(|| {
        let sim = sim.insert(Sim::new(n, knobs, seed));
        if let Some(on) = catch_up {
            sim.catch_up = on;
        }
        sim.run()
    });
    outcome.map_err(|e| {
        let text = panic_text(&*e);
        Box::new((
            format!("row {row}{early} at {n} voters, seed {seed}: {text}"),
            sim.map(|s| s.stats).unwrap_or_default(),
        ))
    })
}

/// A row's knobs, with `PROTOCOL_SIM_PEER_ACK_LOSS` (parts per million)
/// setting the loss of acknowledgements to followers in every row
/// (task-d78): the weekly sweep runs every row under it, which is what
/// found row 4's seed 720, and rows 16 and 17 alone would not have.
fn row_knobs(row: u8) -> Knobs {
    let mut knobs = Knobs::row(row);
    if let Some(loss) = std::env::var("PROTOCOL_SIM_PEER_ACK_LOSS")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        knobs.peer_ack_loss = loss;
    }
    // `PROTOCOL_SIM_ANSWER_ON_RELEASE` (parts per million): the share of
    // commands answered on the leader's release alone (task-d100, step A).
    if let Some(share) = std::env::var("PROTOCOL_SIM_ANSWER_ON_RELEASE")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        knobs.answer_on_release = share;
    }
    // `PROTOCOL_SIM_RELAY` (parts per million): the share of marked
    // commands relayed to their ballot's leader alone (task-d102, step B).
    if let Some(share) = std::env::var("PROTOCOL_SIM_RELAY")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        knobs.relay = share;
    }
    // `PROTOCOL_SIM_FRAMES` (parts per million): the chance per step a
    // leader sends its turn's proposals in frames (task-d102).
    if let Some(share) = std::env::var("PROTOCOL_SIM_FRAMES")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        knobs.frames = share;
    }
    // `PROTOCOL_SIM_PAGE`: the most commands a donor's page carries
    // (task-d25 review), at least one.
    if let Some(page) = std::env::var("PROTOCOL_SIM_PAGE")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
    {
        knobs.page = page.max(1);
    }
    // `PROTOCOL_SIM_FORGET_ROWS` (parts per million): the share of
    // commands donors serve with no decided record (#303 review).
    if let Some(share) = std::env::var("PROTOCOL_SIM_FORGET_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        knobs.forget_rows = share;
    }
    // `PROTOCOL_SIM_FORGET_EVERYWHERE=1`: every donor withholds the drawn
    // commands' records, as before seed 73's fix (#307 review).
    if std::env::var("PROTOCOL_SIM_FORGET_EVERYWHERE").as_deref() == Ok("1") {
        knobs.forget_everywhere = true;
    }
    // `PROTOCOL_SIM_FAIL_QUEUE=0` fails one batch at a time where the row
    // fails the queue behind it, `=1` the queue where it doesn't.
    match std::env::var("PROTOCOL_SIM_FAIL_QUEUE").as_deref() {
        Ok("0") => knobs.fail_queue = false,
        Ok("1") => knobs.fail_queue = true,
        _ => {}
    }
    // `PROTOCOL_SIM_FENCE`: `0` leaves every voter's store unfenced at a
    // promise, `1` fences it in every run, and unset fences about half the
    // seeds (`Fence::BySeed`).
    knobs.fence = Fence::from_env(std::env::var("PROTOCOL_SIM_FENCE").ok().as_deref());
    knobs
}

/// Seeds a negative control may take to fail (task-d98, task-d90).
const NEGATIVE_CONTROL_SEEDS: u64 = 200;

/// Seeds per scenario and size. `PROTOCOL_SIM_SEEDS` raises it for a
/// longer local search.
fn seeds() -> u64 {
    std::env::var("PROTOCOL_SIM_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12)
}

fn run_row(row: u8) {
    let mut failures = Vec::new();
    let mut totals = Stats::default();
    // Runs that learned nothing, and runs that did, at three and five.
    let (mut idle, mut busy) = ([0u32; 2], [0u32; 2]);
    // Rows 1 and 2 run each seed again with task-d98's early proposals
    // and the faults that reach them, so the rows keep what they read
    // with today's barrier and read the early send too.
    // Row 22 too: early proposals put followers' pre-acceptances out
    // ahead of the leader's batch, in the window it crashes the leader in.
    let variants: &[bool] = if row == 1 || row == 2 || row == 22 {
        &[false, true]
    } else {
        &[false]
    };
    // Row 21's cut (below) is reached in few runs: a follower crashed
    // while it wrote a payload row again, in 15 to 20 of the 120 runs of
    // seeds 0 to 59. A schedule change can leave the default seeds short
    // of it, as keeping a failed catch-up window in hand did, so the next
    // as many seeds then run too, each checked as every seed is. Raising
    // the row's fault draws instead would move its kept seeds' schedules.
    let cut_21 = |t: &Stats| t.restored_without_payload > 0 && t.payload_crashes > 0;
    for range in [0..seeds(), seeds()..2 * seeds()] {
        if range.start > 0 && (row != 21 || cut_21(&totals)) {
            break;
        }
        if range.start > 0 {
            println!(
                "row 21: the first {} seeds missed the cut ({} payload crashes, {} restored \
                 without payload); seeds {range:?} run too",
                seeds(),
                totals.payload_crashes,
                totals.restored_without_payload
            );
        }
        for n in [3u8, 5] {
            for (seed, early) in range
                .clone()
                .flat_map(|s| variants.iter().map(move |e| (s, *e)))
            {
                match run_kept(n, row, seed, None, None, early, None) {
                    Ok(s) => {
                        if s.learned == 0 {
                            idle[usize::from(n == 5)] += 1;
                        } else {
                            busy[usize::from(n == 5)] += 1;
                        }
                        totals.executed += s.executed;
                        totals.learned += s.learned;
                        totals.campaigns += s.campaigns;
                        totals.crashes += s.crashes;
                        totals.leader_crashes += s.leader_crashes;
                        totals.catch_up_pages += s.catch_up_pages;
                        totals.caught_up += s.caught_up;
                        totals.ballots += s.ballots;
                        totals.heal_steps = totals.heal_steps.max(s.heal_steps);
                        totals.conflicts += s.conflicts;
                        totals.peak_records = totals.peak_records.max(s.peak_records);
                        totals.peak_ledger = totals.peak_ledger.max(s.peak_ledger);
                        totals.peak_bindings = totals.peak_bindings.max(s.peak_bindings);
                        totals.peak_held = totals.peak_held.max(s.peak_held);
                        totals.peak_examinations_pct =
                            totals.peak_examinations_pct.max(s.peak_examinations_pct);
                        totals.decisions = fold(totals.decisions, &s.decisions.to_be_bytes());
                        totals.released += s.released;
                        totals.compared += s.compared;
                        totals.executions_lost += s.executions_lost;
                        totals.peak_undurable = totals.peak_undurable.max(s.peak_undurable);
                        totals.total_crashes += s.total_crashes;
                        totals.cut_decided += s.cut_decided;
                        totals.votes_checked += s.votes_checked;
                        totals.payload_crashes += s.payload_crashes;
                        totals.payload_windows += s.payload_windows;
                        totals.payload_failures += s.payload_failures;
                        totals.queue_failures += s.queue_failures;
                        totals.queue_orders += s.queue_orders;
                        totals.fenced += s.fenced;
                        totals.fence_restarts += s.fence_restarts;
                        totals.restored_without_payload += s.restored_without_payload;
                        totals.cut_released += s.cut_released;
                        totals.cut_durable += s.cut_durable;
                        totals.gate_windows += s.gate_windows;
                        totals.gate_crashes += s.gate_crashes;
                        totals.left_out += s.left_out;
                        for (all, one) in totals.remembered.iter_mut().zip(s.remembered) {
                            *all += one;
                        }
                        totals.remembered_marked += s.remembered_marked;
                        totals.remembered_by_leader += s.remembered_by_leader;
                        totals.remembered_again += s.remembered_again;
                        totals.replaced += s.replaced;
                        totals.replaced_at_timer += s.replaced_at_timer;
                        totals.orders_checked += s.orders_checked;
                        totals.in_one_order += s.in_one_order;
                        totals.across_a_gap += s.across_a_gap;
                        totals.orders_too_wide += s.orders_too_wide;
                        totals.early_sends += s.early_sends;
                        totals.window_crashes += s.window_crashes;
                        totals.window_deposes += s.window_deposes;
                        totals.left_out_executed += s.left_out_executed;
                        totals.answered_on_release += s.answered_on_release;
                        totals.released_again += s.released_again;
                        totals.relayed += s.relayed;
                        totals.relay_fallbacks += s.relay_fallbacks;
                        totals.relayed_proposals += s.relayed_proposals;
                        totals.frames += s.frames;
                        totals.framed += s.framed;
                        totals.donor_crashes += s.donor_crashes;
                        totals.donor_crashes_taken += s.donor_crashes_taken;
                        totals.donor_crashes_again += s.donor_crashes_again;
                        totals.stopped_ballot += s.stopped_ballot;
                        totals.stopped_stale += s.stopped_stale;
                        totals.asked_ahead += s.asked_ahead;
                        totals.taken_ahead += s.taken_ahead;
                        totals.undecided_served += s.undecided_served;
                        totals.stopped_undecided += s.stopped_undecided;
                        totals.behind += s.behind;
                        totals.behind_unexecuted += s.behind_unexecuted;
                        totals.behind_undecided += s.behind_undecided;
                        totals.behind_unexecuted_undecided += s.behind_unexecuted_undecided;
                        totals.report_waits += s.report_waits;
                        totals.commit_dependency_refusals += s.commit_dependency_refusals;
                        totals.held_for_execution += s.held_for_execution;
                        totals.half_initialized += s.half_initialized;
                        totals.unreported_drops += s.unreported_drops;
                        totals.unreported_drop_runs += s.unreported_drop_runs;
                        totals.bound_unreported += s.bound_unreported;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!("row {row}: {totals:?}; runs that learned nothing (3, 5 voters): {idle:?}");
    assert_none_failed(&failures);
    // The scenario did something: commands executed, and elections and
    // crashes happened.
    assert!(
        totals.executed > 0 && totals.campaigns > 0,
        "row {row} ran idle: {totals:?}"
    );
    // The premises of the whole-system proof were asked of something: reports
    // remembered a decision, and order checks and selections were read. No
    // release build keeps what a selection was made from.
    if cfg!(debug_assertions) {
        assert!(
            totals.remembered.iter().sum::<usize>() > 0
                && totals.remembered_again > 0
                && totals.orders_checked > totals.orders_too_wide
                && totals.in_one_order > 0,
            "row {row} asked nothing of its selections: {totals:?}"
        );
    }
    // With the fence on (`Knobs::fence`) in some run, some promise refused
    // a batch queued under a ballot left behind: the fence was reached, not
    // only configured (#314 review). Fenced by seed, about half the runs
    // are.
    if row_knobs(row).fence != Fence::Off {
        assert!(
            totals.fenced > 0,
            "row {row} fenced no batch at a promise: {totals:?}"
        );
    }
    // At each size, most runs learned something: the frontend's oracles
    // (one dependency set, every learned decision executed) are not
    // vacuous there.
    for (size, (i, b)) in ["three", "five"].iter().zip(idle.iter().zip(busy)) {
        assert!(
            b > *i,
            "row {row} at {size} voters: {i} runs learned nothing, {b} did"
        );
    }
    // Row 1 is defined by a leader failing: a schedule that never took
    // the crash branch against a leader has lost its coverage.
    if row == 1 {
        assert!(
            totals.leader_crashes > 0,
            "row 1 crashed no leader: {totals:?}"
        );
    }
    // Row 19 is defined by its cuts (task-d90): every voter crashed at
    // each of them, executions lost to it, and results released and then
    // executed again.
    if row == 19 || row == 23 {
        assert!(
            totals.cut_decided > 0
                && totals.cut_released > 0
                && totals.cut_durable > 0
                && totals.executions_lost > 0
                && totals.compared > 0,
            "row 19 missed a cut: {totals:?}"
        );
    }
    // Row 21 is defined by its failed payload batches (task-d90, point
    // 4): records restored with a dependency row and no payload row, and
    // a follower crashed while it wrote one's payload row again.
    // With its queue failed (`fail_queue`, off under
    // `PROTOCOL_SIM_FAIL_QUEUE=0`), batches behind a failed one, and a
    // command's batches failed in order.
    if row == 21 {
        let queued =
            !row_knobs(row).fail_queue || totals.queue_failures > 0 && totals.queue_orders > 0;
        assert!(
            totals.payload_failures > 0
                && queued
                && totals.restored_without_payload > 0
                && totals.payload_crashes > 0,
            "row 21 missed its cut: {totals:?}"
        );
    }
    // Row 22 is defined by its leader crashes in task-d89's window.
    if row == 22 {
        assert!(
            totals.gate_windows > 0 && totals.gate_crashes > 0,
            "row 22 never crashed a leader in the gate's window: {totals:?}"
        );
    }
    // A row run with marked commands (`PROTOCOL_SIM_ANSWER_ON_RELEASE`)
    // answered some on a release alone (task-d100 step A): a sweep with
    // the knob can't pass without reaching the rule.
    if row_knobs(row).answer_on_release > 0 {
        assert!(
            totals.answered_on_release > 0,
            "row {row} answered no marked command on its release: {totals:?}"
        );
    }
    // A row run with relayed commands (`PROTOCOL_SIM_RELAY`) relayed
    // some, and their leaders proposed them with the payload (task-d102).
    if row_knobs(row).answer_on_release > 0 && row_knobs(row).relay > 0 {
        assert!(
            totals.relayed > 0 && totals.relayed_proposals > 0,
            "row {row} relayed no command: {totals:?}"
        );
    }
    // A row run with frames (`PROTOCOL_SIM_FRAMES`) sent some, each of
    // more than one proposal (task-d102).
    if row_knobs(row).frames > 0 {
        assert!(
            totals.frames > 0 && totals.framed > totals.frames,
            "row {row} sent no proposal frame: {totals:?}"
        );
    }
    // Row 24 is defined by its donors crashed (task-d106, #213 review):
    // with a page on its way, with a page taken, and twice in a row for
    // one voter. Healing then requires every voter caught up.
    if row == 24 && std::env::var_os("PROTOCOL_SIM_NO_CATCH_UP").is_none() {
        assert!(
            totals.donor_crashes > totals.donor_crashes_taken
                && totals.donor_crashes_taken > 0
                && totals.donor_crashes_again > 0,
            "row 24 missed a donor crash: {totals:?}"
        );
    }
    // Oracle 9 ran.
    assert!(
        totals.votes_checked > 0,
        "row {row} checked no vote: {totals:?}"
    );
    // Rows that send early read the window they were made for: proposals
    // left early, and leaders were crashed and deposed while one was not
    // durable (task-d98).
    if variants.contains(&true) || row == 18 || row == 23 {
        assert!(
            totals.early_sends > 0 && totals.window_crashes > 0 && totals.window_deposes > 0,
            "row {row} never reached the early window: {totals:?}"
        );
    }
}

/// task-d100, step A: rows 1, 9 and 14 with half their commands answered
/// on the leader's release alone, at three and five voters. Marked and
/// unmarked commands mix on the same keys; every oracle holds, and after
/// healing every marked command is answered on a release, on one its
/// leader published again for a duplicate, or from its host's record, as
/// any entry is. `PROTOCOL_SIM_ANSWER_ON_RELEASE` runs every row so, at
/// every loss and both catch-up settings, as the weekly sweep can.
#[test]
fn answer_on_release_rows() {
    let mut failures = Vec::new();
    let (mut answered, mut again) = (0usize, 0usize);
    let (mut remembered, mut by_leader) = (0usize, 0usize);
    for row in [1u8, 9, 14] {
        let mut knobs = row_knobs(row);
        knobs.answer_on_release = 500_000;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, None) {
                    Ok(stats) => {
                        answered += stats.answered_on_release;
                        again += stats.released_again;
                        remembered += stats.remembered_marked;
                        by_leader += stats.remembered_by_leader;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!(
        "answered {answered}, again {again}, remembered {remembered}, {by_leader} by the leader's own"
    );
    assert_none_failed(&failures);
    if cfg!(debug_assertions) {
        assert!(
            remembered > 0,
            "no selection was asked of a decision that no frontend heard a vote of"
        );
        assert!(
            by_leader > 0,
            "nor of one that takes the leader's own adoption"
        );
    }
    assert!(answered > 0, "no command was answered on a release alone");
    assert!(again > 0, "no leader published a release again");
}

/// task-d102, task-d100's step B: rows 1, 9 and 14 with half their
/// commands answered on the release alone and most of those relayed to
/// their ballot's leader alone, at three and five voters. The leader
/// proposes a relayed command with its payload, the followers adopt it
/// from the proposal without pre-accepting it, and one presented at a
/// voter that isn't leading is refused and falls back to every host.
/// Relayed, step-A and unmarked commands mix on the same keys; every
/// oracle holds, and after healing every marked command is answered.
#[test]
fn relayed_rows() {
    let mut failures = Vec::new();
    let (mut answered, mut relayed, mut proposals, mut fallbacks) =
        (0usize, 0usize, 0usize, 0usize);
    for row in [1u8, 9, 14] {
        let mut knobs = row_knobs(row);
        knobs.answer_on_release = 500_000;
        knobs.relay = 750_000;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, None) {
                    Ok(stats) => {
                        answered += stats.answered_on_release;
                        relayed += stats.relayed;
                        proposals += stats.relayed_proposals;
                        fallbacks += stats.relay_fallbacks;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    assert_none_failed(&failures);
    assert!(answered > 0, "no command was answered on a release alone");
    assert!(relayed > 0, "no command was relayed to a leader");
    assert!(proposals > 0, "no proposal carried its payload");
    assert!(fallbacks > 0, "no relayed command fell back");
}

/// The batched round's frames (task-d102): rows 1, 9, 14 and 23 at three
/// and five voters, each leader's fresh proposals sent in frames cut at
/// random steps, with half the commands marked and most of those relayed,
/// so frames carry payloads. Row 23 sends early, so a frame leaves before
/// its batches are durable too. Every oracle holds, frames were sent with
/// more than one proposal each, and relayed proposals rode in them.
#[test]
fn framed_rows() {
    let mut failures = Vec::new();
    let (mut frames, mut framed, mut relayed) = (0usize, 0usize, 0usize);
    for row in [1u8, 9, 14, 23] {
        let mut knobs = row_knobs(row);
        knobs.answer_on_release = 500_000;
        knobs.relay = 750_000;
        knobs.frames = 300_000;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, None) {
                    Ok(stats) => {
                        frames += stats.frames;
                        framed += stats.framed;
                        relayed += stats.relayed_proposals;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    assert_none_failed(&failures);
    assert!(frames > 0, "no proposal frame was sent");
    assert!(
        framed > frames,
        "frames held one proposal each: {framed} in {frames}"
    );
    assert!(relayed > 0, "no relayed proposal was sent");
}

/// Pages asked ahead under faults (task-d25 review): at a page of 125 no
/// row's page leaves the next asked ahead of a window in hand, so the
/// simulator never reached the ask ahead (0 of 1.19 M pages at 100 seeds)
/// and its only randomized cover was the ordering test in `catch_up.rs`,
/// with one ballot and one donor. Here rows 1, 9, 12 and 24 run with
/// pages of three commands, as a donor whose byte bound cuts its pages:
/// crashes, elections, lost and held-back frames, and donors crashed while
/// they serve, with a page asked ahead. Every oracle holds, and pages were
/// asked ahead and taken behind a window in hand. Catch-up is on whatever
/// `PROTOCOL_SIM_NO_CATCH_UP` says: this is its test.
#[test]
fn rows_with_pages_of_three_ask_ahead() {
    let mut failures = Vec::new();
    let (mut pages, mut asked, mut taken) = (0u64, 0u64, 0u64);
    for row in [1u8, 9, 12, 24] {
        let mut knobs = row_knobs(row);
        knobs.page = 3;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, Some(true)) {
                    Ok(stats) => {
                        pages += u64::from(stats.catch_up_pages);
                        asked += stats.asked_ahead;
                        taken += stats.taken_ahead;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!("pages of three: {pages} pages, {asked} asked ahead, {taken} taken ahead");
    assert_none_failed(&failures);
    assert!(
        asked > 0 && taken > 0,
        "no page asked ahead ({asked}) or taken ahead ({taken}) of {pages}"
    );
}

/// Donors that kept no record of a command's decision, under faults
/// (#303 review, seed 73). No row drops a donor's dependency row of an
/// executed command, so the simulator never serves an entry with no
/// decided record (none in every row at 40 seeds). Here rows 1, 9, 12
/// and 24 run with one donor in twenty commands withholding the record,
/// while elections, crashes, failed batches and Syncs go on around it.
/// The voter served such an entry ends its window before it and asks
/// another donor, and every run heals: every oracle holds and every
/// voter executes everything. The follower's debug check that no window
/// runs a command with no decided record runs where debug assertions are
/// on. When the window ran such a command with no dependencies of its
/// own instead, review's heavier knob, withholding at every donor, found
/// two commands at one position and two dependency sets: a vote and an
/// order that window took out of a report.
#[test]
fn rows_with_donors_that_kept_no_rows() {
    let mut failures = Vec::new();
    let (mut pages, mut served, mut stopped) = (0u64, 0u64, 0u64);
    for row in [1u8, 9, 12, 24] {
        let mut knobs = row_knobs(row);
        knobs.forget_rows = 50_000;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, Some(true)) {
                    Ok(stats) => {
                        pages += u64::from(stats.catch_up_pages);
                        served += stats.undecided_served;
                        stopped += stats.stopped_undecided;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!(
        "donors that kept no rows: {pages} pages, {served} entries with no decided record, \
         {stopped} windows stopped at one"
    );
    assert_none_failed(&failures);
    assert!(
        served > 0 && stopped > 0,
        "no window stopped at an entry with no decided record in {pages} pages"
    );
}

/// The two runs review's heavier knob stopped a campaign in when it
/// withheld a command's record at every donor (`IncompatibleAccepted`),
/// with one donor withholding each instead: row 12 at three voters, seed
/// 22, and row 1 with answers on release, seed 38, each with three in
/// ten commands withheld. Each voter served an entry with no decided
/// record ends its window and asks another donor, and both heal. With
/// the record withheld at every donor, or at the one voter that has
/// executed the command, the refusal leaves the voter nowhere to get
/// it, and no voter of one epoch withholds it in `coordd`.
#[test]
fn the_two_campaign_stops_heal_when_another_donor_serves_the_record() {
    // Both were found before the simulator fenced a store at a promise.
    let mut row_12 = kept_knobs(12, false, None, None);
    row_12.forget_rows = 300_000;
    row_12.fence = Fence::Off;
    let mut row_1 = kept_knobs(1, false, None, None);
    row_1.forget_rows = 300_000;
    row_1.answer_on_release = 500_000;
    row_1.fence = Fence::Off;
    let outcomes = [
        ("row 12, seed 22", run_knobs(3, row_12, 22, Some(true))),
        (
            "row 1 with answers on release, seed 38",
            run_knobs(3, row_1, 38, Some(true)),
        ),
    ];
    for (run, outcome) in outcomes {
        let stats = outcome.unwrap_or_else(|e| panic!("{run}: {e}"));
        assert!(
            stats.undecided_served > 0,
            "{run}: no donor served an entry with no decided record"
        );
    }
}

/// The voters left lead after the voter ahead of them all campaigned and
/// was lost for good, with a minority ([`Knobs::lose_ahead`], task-d179).
/// Each holds campaigns back for what the lost one alone had executed.
/// Every other heal restarts every voter, which clears that wait, so no
/// row found that it had no end. Without the end, 6 of this row's 24
/// default runs never lead again: 3 at three voters and 3 at five.
#[test]
fn row_10_the_voters_left_lead_after_the_one_ahead_is_lost_for_good() {
    let knobs = Knobs {
        lose_ahead: true,
        decide_nothing: Some(true),
        ..Knobs::row(10)
    };
    let mut failures = Vec::new();
    for n in [3u8, 5] {
        let mut left_behind = 0;
        for seed in 0..seeds() {
            match run_knobs(n, knobs, seed, Some(true)) {
                Ok(s) => {
                    assert!(s.healed, "{n} voters, seed {seed}: {s:?}");
                    // Every voter left, a majority.
                    left_behind +=
                        u32::from(s.left_behind_a_lost_voter == u32::from(n).div_ceil(2));
                }
                Err(e) => failures.push(e),
            }
        }
        println!("{n} voters: {left_behind} runs left every voter behind the lost one");
        assert!(
            left_behind > 0 || !failures.is_empty(),
            "no run at {n} voters left every voter behind the lost one"
        );
    }
    assert!(
        failures.is_empty(),
        "{} runs failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Seed 5156's knobs (row 10), which the holders-gone tests share: the
/// voters holding the command a campaign gave up on are destroyed when
/// `destroy`, and the moment is only marked otherwise
/// ([`Knobs::holders_gone`]), with task-d121's rule set to `rule`.
fn holders_gone_knobs(destroy: bool, rule: bool) -> Knobs {
    Knobs {
        peer_ack_loss: 750_000,
        hold: 160_000,
        campaign: 12_000,
        crash: 5_000,
        holders_gone: Some(destroy),
        decide_nothing: Some(rule),
        ..Knobs::row(10)
    }
}

/// Option (c)'s permanent case (task-d121): the one voter that held a
/// command another depends on loses its storage for good. Row 10 at
/// three voters under task-d119's targeted schedule (acknowledgements to
/// followers lost three times in four, no catch-up, holds, campaigns and
/// crashes as its runs set them), seed 5156. Every voter is down, and
/// node 0 alone holds the command in its rows, when a
/// campaign is given up as `Behind` on it: a selection names it as a
/// dependency and no report holds it. With node 0's storage destroyed,
/// the two voters left are restarted three times more each while healing
/// and neither ever leads: each campaign is given up as `Behind` on the
/// same command, which nothing can bring back. With node 0's storage
/// only marked, the same run leads again. Task-d121 reads such a
/// dependency as undecided, and then this run leads.
///
/// Task-d121 found it with seed 2135. That run no longer reaches the moment
/// since task-d139 counts an adoption durable by its own batch only, and
/// seed 5156 reaches it either way. The wait for unread reports (task-d120)
/// is on, as it ships, and it does not lead either (lead on #336): a
/// destroyed holder never reports, so each wait ends at its bound and the
/// campaign is given up as before.
#[test]
fn a_dependency_whose_only_holder_is_destroyed_leaves_the_domain_without_a_leader() {
    // Without the rule, whatever the environment says.
    let knobs = |destroy| holders_gone_knobs(destroy, false);
    let run =
        |destroy| run_knobs(3, knobs(destroy), 5156, Some(false)).unwrap_or_else(|e| panic!("{e}"));
    let (gone, marked) = (run(true), run(false));
    let Some(on) = gone.gone_on else {
        panic!("seed 5156 no longer reaches a moment with every holder down: {gone:?}");
    };
    assert_eq!(
        marked.gone_on,
        Some(on),
        "the control marks another command"
    );
    assert_eq!(gone.gone, 0b001, "not node 0 alone destroyed");
    assert!(
        !gone.led_after_gone,
        "a voter led after {}'s only holder was destroyed",
        short(&on)
    );
    assert!(
        gone.behind_after_gone_on_it > 0,
        "no campaign given up as `Behind` on {} after the mark",
        short(&on)
    );
    // Task-d121's condition 5 doesn't keep the rule off it: no campaign
    // given up after the mark had a selection that dropped a candidate
    // behind a command no report holds (its C0).
    assert_eq!(
        gone.behind_after_gone_undecided, 0,
        "a selection after the mark dropped a candidate behind an unreported command"
    );
    assert!(
        gone.boots_after_gone >= 2 * GONE_BOOTS,
        "the two voters left booted {} times after the mark",
        gone.boots_after_gone
    );
    assert!(
        marked.led_after_gone,
        "the control never led after the mark: the stall is not the destroyed storage's"
    );
    assert_eq!(marked.gone, 0, "the control destroyed storage");
}

/// The same run under task-d121's rule (its acceptance: the test above
/// flips). Node 0's storage is destroyed as before; the two voters left
/// decide the command it alone held as nothing, lead, and settle every
/// command their own clients submitted. With the storage only marked the
/// run leads too, and decides nothing as nothing on the marked command
/// it brings back.
///
/// The report wait is on, as it ships. The two voters left decide the
/// nothing only because the leader counts its own vote for it
/// (`Leader::adopt_own`): without that, the nothing and the chain
/// behind it waited for a third vote that never came.
#[test]
fn a_dependency_whose_only_holder_is_destroyed_is_decided_as_nothing_and_the_survivors_lead() {
    let knobs = |destroy| holders_gone_knobs(destroy, true);
    let run =
        |destroy| run_knobs(3, knobs(destroy), 5156, Some(false)).unwrap_or_else(|e| panic!("{e}"));
    let (gone, marked) = (run(true), run(false));
    println!("destroyed: {gone:?}");
    println!("marked: {marked:?}");
    let Some(on) = gone.gone_on else {
        panic!("seed 5156 no longer reaches a moment with every holder down: {gone:?}");
    };
    assert_eq!(gone.gone, 0b001, "not node 0 alone destroyed");
    assert!(
        gone.led_after_gone,
        "no voter led after {}'s only holder was destroyed",
        short(&on)
    );
    assert!(
        gone.nothing_executed > 0,
        "nothing executed as nothing: {gone:?}"
    );
    assert!(
        gone.gone_on_nothing,
        "{} was not executed as nothing: {gone:?}",
        short(&on)
    );
    assert!(gone.healed, "the voters left did not settle: {gone:?}");
    // A command submitted once they have commits at both (the run fails
    // otherwise).
    assert!(
        gone.probe_rounds.is_some(),
        "no command submitted after the heal: {gone:?}"
    );
    assert!(
        marked.led_after_gone,
        "the control never led after the mark"
    );
    assert!(
        marked.probe_rounds.is_some(),
        "no command submitted after the control's heal: {marked:?}"
    );
}

/// Seed 4410 at five voters (task-d121's acceptance, the five-voter
/// flip): both shapes of the stall in one run. Row 10, task-d119's
/// targeted schedule as above, no catch-up, the report wait on as it
/// ships. When the knob destroys node 1, no report of the other four
/// holds `c175`, a dependency of an entry they carry, nor the payloads of
/// `2bb4`, `7f45`, `8d75` and `5a96`, which they hold at ACCEPT (the
/// payload shape).
///
/// Without the rule, each campaign after that is given up as `Behind` on
/// `c175`, and no voter leads again. With the rule, the four voters left
/// decide all five as nothing, lead and settle every command their own
/// clients submitted. With node 1 only marked, the run leads either way
/// and decides nothing as nothing.
///
/// Seed 2971 stood here until task-d150. Its control waited for ever on a
/// payload instead, as `HalfInitialized`. That wait is the control of
/// `under_the_rule_an_acceptance_no_report_holds_a_payload_for_waits_the_bound_and_is_nothing`
/// in `activation.rs`.
#[test]
fn seed_4410_decides_both_shapes_as_nothing_at_five_voters_and_the_survivors_lead() {
    let knobs = holders_gone_knobs;
    // The runs whose rows the test reads, kept whole.
    let kept = |destroy| {
        let mut sim = Sim::new(5, knobs(destroy, true), 4410);
        sim.catch_up = false;
        let stats = sim.run();
        (sim, stats)
    };
    let (ruled, gone) = kept(true);
    let Some(on) = gone.gone_on else {
        panic!("seed 4410 no longer reaches a moment with every holder down: {gone:?}");
    };
    assert_eq!(gone.gone, 0b10, "not node 1 alone destroyed");
    assert!(
        gone.gone_on_nothing,
        "{} was not executed as nothing: {gone:?}",
        short(&on)
    );
    assert_eq!(
        gone.nothing_executed, 5,
        "not `c175` and the four payloads node 1 alone held executed as nothing: {gone:?}"
    );
    // The selection counter's positive control (Astra on #337): the
    // selection that leads decides `c175` as a re-proposal and marks the
    // four adopted entries, five in all, which the zero of seeds 8770 and
    // 10776 is read against.
    assert_eq!(
        (gone.nothing_selected, gone.nothing_marked),
        (5, 4),
        "not every selected nothing counted: {gone:?}"
    );
    // By identity (Astra on #336): `c175`, and the four whose payloads
    // node 1 alone held, each executed as nothing at all four voters left.
    let nothings: Vec<CommandId> = ruled
        .executed_as_nothing
        .iter()
        .filter(|(_, n)| **n)
        .map(|(c, _)| *c)
        .collect();
    let mut names: Vec<String> = nothings.iter().map(short).collect();
    names.sort();
    assert_eq!(
        names,
        ["2bb4", "5a96", "7f45", "8d75", "c175"],
        "the commands executed as nothing"
    );
    assert!(nothings.contains(&on), "{} is not among them", short(&on));
    for i in [0usize, 2, 3, 4] {
        for c in &nothings {
            assert!(
                ruled.nodes[i].executed.contains(c),
                "node {i} did not execute {}",
                short(c)
            );
        }
    }
    assert!(
        gone.led_after_gone,
        "no voter led after {}'s only holder was destroyed",
        short(&on)
    );
    assert!(gone.healed, "the voters left did not settle: {gone:?}");
    // A command submitted once they have commits at all four (the run
    // fails otherwise).
    assert!(
        gone.probe_rounds.is_some(),
        "no command submitted after the heal: {gone:?}"
    );
    assert_eq!(
        gone.nothing_kept_by_drop, 0,
        "condition 5 kept the rule off a selection"
    );
    // A voter asking node 0 for what follows the command before `8d75`
    // (Astra on #336): the page goes on past the nothing, which it
    // carries with no payload, its nothing row and the refusal's digest,
    // and the next command's result is the one node 0 executed.
    let unpaid = nothings
        .iter()
        .copied()
        .find(|c| short(c) == "8d75")
        .expect("8d75");
    let order = &ruled.nodes[0].executed[..ruled.nodes[0].durable_executed];
    let at = order
        .iter()
        .position(|c| *c == unpaid)
        .expect("node 0 executed 8d75");
    assert_eq!(at, 15, "8d75 is not node 0's 16th execution");
    let next = order[at + 1];
    assert_eq!(short(&next), "20e0", "the command after 8d75");
    let Some(ProtocolMessage::CatchUpPage { entries, .. }) =
        ruled.page(0, ballot(1, 0), ExecutionPosition::new(15).unwrap())
    else {
        panic!("node 0 served no page after position 15");
    };
    assert!(entries.len() >= 2, "the page stops at 8d75: {entries:?}");
    let nothing = &entries[0];
    assert_eq!(nothing.command, unpaid);
    assert_eq!(nothing.position.get(), 16);
    assert!(nothing.payload.is_none(), "8d75 served with a payload");
    assert!(
        nothing
            .decided
            .as_ref()
            .is_some_and(CommandRecord::is_nothing),
        "8d75 served without its nothing row: {:?}",
        nothing.decided
    );
    assert_eq!(nothing.result_digest, digest_of(&nothing_response(&unpaid)));
    let after = &entries[1];
    assert_eq!(after.command, next);
    assert_eq!(after.position.get(), 17);
    assert!(after.payload.is_some(), "20e0 served with no payload");
    assert!(
        after.decided.as_ref().is_some_and(|d| !d.is_nothing()),
        "20e0 served without its row: {:?}",
        after.decided
    );
    assert_eq!(
        after.result_digest,
        digest_of(&ruled.released[&next]),
        "20e0's served result is not the one node 0 executed"
    );
    assert_ne!(after.result_digest, digest_of(&nothing_response(&next)));

    // Control: the rule off, node 1 destroyed. Every campaign after the
    // mark is given up as `Behind` on `c175`, and no voter leads again.
    let off = run_knobs(5, knobs(true, false), 4410, Some(false))
        .unwrap_or_else(|e| panic!("the run without the rule failed: {e}"));
    assert_eq!(off.gone, 0b10, "the control destroyed another voter");
    assert!(
        off.gone_on.is_some_and(|c| short(&c) == "c175"),
        "the control marks another command: {off:?}"
    );
    assert!(
        !off.led_after_gone,
        "the run without the rule led after the mark"
    );
    assert!(
        off.behind_after_gone > 0 && off.behind_after_gone == off.behind_after_gone_on_it,
        "the control gave up on another command: {off:?}"
    );

    // Control: node 1 only marked. The run leads with the rule, decides
    // nothing as nothing, and every voter executes the five with their
    // payloads.
    let (kept_all, marked) = kept(false);
    for c in &nothings {
        assert_ne!(
            kept_all.executed_as_nothing.get(c),
            Some(&true),
            "the control executed {} as nothing",
            short(c)
        );
        for i in 0..5usize {
            assert!(
                kept_all.nodes[i].executed.contains(c),
                "in the control node {i} did not execute {}",
                short(c)
            );
        }
    }
    assert_eq!(
        marked.gone_on,
        Some(on),
        "the control marks another command"
    );
    assert_eq!(marked.gone, 0, "the control destroyed storage");
    assert!(
        marked.led_after_gone,
        "the control never led after the mark"
    );
    assert_eq!(
        marked.nothing_executed, 0,
        "the control decided a command as nothing with every holder kept"
    );
    assert!(
        marked.probe_rounds.is_some(),
        "no command submitted after the control's heal: {marked:?}"
    );
}

/// The selection counter's carry-only control (Astra on #337): in seed
/// 7843 (row 10, five voters, seed 4410's knobs; seed 3212 until a page
/// woke what waits on it, #390), the three nothings the voters left
/// execute are decided by a selection that never leads. The selection that
/// then leads carries them as marked entries without deciding them, so it
/// counts them as carried and selects none. Counted from the Sync's
/// markers, as before, the carried three read as selected.
#[test]
fn seed_7843_leads_with_nothings_it_carried_and_selects_none() {
    // Catch-up pinned on, whatever the environment says (Gemini on #338).
    let stats = match run_knobs_keeping(5, holders_gone_knobs(true, true), 7843, Some(true)) {
        Ok(stats) => stats,
        Err(failed) => panic!("{}", failed.0),
    };
    assert!(
        stats.gone_on.is_some(),
        "seed 7843 no longer reaches a moment with every holder down: {stats:?}"
    );
    assert!(stats.led_after_gone, "no voter led after the mark");
    assert_eq!(stats.nothing_executed, 3, "not three nothings: {stats:?}");
    assert_eq!(
        stats.nothing_selected, 0,
        "a selection counted nothings an earlier ballot decided: {stats:?}"
    );
    assert!(
        stats.nothing_carried >= 3,
        "the leading selection carried no nothing: {stats:?}"
    );
}

/// Lever 2, step 1: followers' journals complete runs of batches at
/// once, each run handed over as one step of storage events, under rows
/// that crash leaders, repeat elections, fail payload batches with the
/// queue behind them, and execute late, with leaders sending frames.
/// Every row's checks hold, debug builds check each learning pass passed
/// over against every accepted command, and the steps pass some over.
///
/// Among them, passes passed over while a follower campaigned and at a
/// catch-up window's batch made durable: the two cases
/// `Follower::storage_touches_only` once ruled out and no longer does
/// (#269 review). The check holds there too.
#[test]
fn rows_with_storage_steps_learn_once_a_step() {
    let mut failures = Vec::new();
    let (mut skipped, mut campaigning, mut window) = (0u64, 0u64, 0u64);
    for row in [1u8, 9, 21, 23] {
        let mut knobs = row_knobs(row);
        knobs.storage_steps = true;
        knobs.frames = 500_000;
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, None) {
                    Ok(stats) => {
                        skipped += stats.storage_passes_skipped;
                        campaigning += stats.storage_passes_skipped_campaigning;
                        window += stats.storage_passes_skipped_window;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!(
        "storage steps: {skipped} learning passes passed over, \
         {campaigning} while campaigning, {window} at a catch-up window's batch"
    );
    assert_none_failed(&failures);
    assert!(skipped > 0, "no step of storage events passed a pass over");
    assert!(
        campaigning > 0,
        "no step passed a pass over while its follower campaigned"
    );
    assert!(
        window > 0,
        "no step passed a pass over at a catch-up window's batch"
    );
}

#[test]
fn row_1_fill_capacity_and_fail_the_leader() {
    run_row(1);
}

#[test]
fn row_2_different_maximum_tentative_sets() {
    run_row(2);
}

#[test]
fn row_3_dense_conflicts_and_an_early_missing_dependency() {
    run_row(3);
}

#[test]
fn row_4_acknowledgement_before_payload_repeated() {
    run_row(4);
}

#[test]
fn row_5_client_or_collector_dies_mid_dissemination() {
    run_row(5);
}

#[test]
fn row_9_repeated_interrupted_elections() {
    run_row(9);
}

#[test]
fn row_10_delayed_old_ballot_messages() {
    run_row(10);
}

#[test]
fn row_12_loss_beyond_the_repair_cache_window() {
    run_row(12);
}

#[test]
fn row_14_lost_responses_and_retries_under_one_identity() {
    run_row(14);
}

#[test]
fn row_16_repeated_elections_with_every_acknowledgement_to_a_follower_lost() {
    run_row(16);
}

#[test]
fn row_17_repeated_elections_with_half_the_acknowledgements_to_a_follower_lost() {
    run_row(17);
}

#[test]
fn row_18_the_leaders_proposal_before_its_batch_is_durable() {
    run_row(18);
}

/// Row 18's negative control (task-d98): with the early proposal reaching
/// the fast-set follower too, a seed at three voters fails the oracle.
/// That follower then counts the proposal with its own fast
/// acknowledgement, which at three voters is a fast quorum, and commits
/// over a vote the leader may lose. If no seed failed, the row would not
/// reach the case the per-follower rule exists for.
///
/// The seeds it failed at are tried first, then a budget wide enough to
/// find another. A failing seed is rare (one in a few hundred), and any
/// change to what the simulator draws moves it: the catch-up probe that
/// goes on until a page or every voter (#98) moved the first one from
/// seed 66 to 492. Re-pinning after each such change would rot (#226
/// review), so the search goes on to `ROW_18_CONTROL_SEEDS`: it stops
/// at the first failure, so while a pinned seed still fails it costs
/// nothing, and it runs long only when the draws moved.
#[test]
fn row_18_fails_when_the_fast_set_follower_gets_the_proposal_early_too() {
    const FAILED_AT: [u64; 2] = [492, 66];
    const ROW_18_CONTROL_SEEDS: u64 = 5_000;
    let knobs = Knobs {
        early_to_fast_set: true,
        ..Knobs::row(18)
    };
    let budget = ROW_18_CONTROL_SEEDS.max(seeds());
    let failed = FAILED_AT
        .into_iter()
        .chain(0..budget)
        .find_map(|seed| run_knobs(3, knobs, seed, None).err());
    let Some(failure) = failed else {
        panic!("row 18 passed {budget} seeds with the fast-set follower sent early too");
    };
    println!("the negative control failed as it should: {failure}");
}

#[test]
fn row_23_early_proposals_with_late_execution() {
    run_row(23);
}

#[test]
fn row_24_a_voter_behind_loses_the_donor_serving_its_pages() {
    run_row(24);
}

#[test]
fn row_19_results_released_before_their_execution_group_is_durable() {
    run_row(19);
}

#[test]
fn row_20_each_vote_on_a_durable_payload_row() {
    run_row(20);
}

#[test]
fn row_21_a_payload_batch_failed_under_a_later_vote() {
    run_row(21);
}

#[test]
fn row_22_the_leader_crashed_in_the_gates_window() {
    run_row(22);
}

/// Row 20's negative control (task-d90, point 4): with a follower's
/// payload rows dropped on their way to its store, some vote leaves on a
/// payload row that is not there, and oracle 9 says so.
///
/// Under task-d121's rule too (C5b, a premise test): the rule reads a
/// command no report holds a payload row for as one no quorum voted for,
/// so a voter's record kept without its payload row would let a
/// selection decide a command executed elsewhere as nothing. Oracle 9
/// fails such a run before any selection reads the report: with the
/// vote check alone switched off, every seed of 200 at three and at five
/// voters still fails, on a follower executing a command whose payload
/// row is durable nowhere or on a leader's own proposal durable without
/// it, with the rule and without.
#[test]
fn row_20_fails_when_a_vote_does_not_rest_on_its_payload_row() {
    for decide_nothing in [false, true] {
        let knobs = Knobs {
            drop_payload_rows: true,
            decide_nothing: Some(decide_nothing),
            ..Knobs::row(20)
        };
        let found = first_failure(3, knobs).or_else(|| first_failure(5, knobs));
        println!("row 20 without payload rows, rule {decide_nothing}: {found:?}");
        assert!(
            found.is_some(),
            "no seed of row 20 failed with followers' payload rows dropped, rule {decide_nothing}"
        );
    }
}

/// A single-page report with no pre-acceptance's payload named present,
/// paginated again so its digests hold (`hide_preaccepted_payloads`).
fn hide_preaccepted(page: coord_consensus::ReportPage) -> coord_consensus::ReportPage {
    if page.total != 1 {
        return page;
    }
    let mut report = coord_consensus::RecoveryReport {
        replica: page.replica,
        ballot: page.ballot,
        committed_ballot: page.committed_ballot,
        entries: page.entries.clone(),
    };
    // Rebuilt unchanged, it is the page sent, or it is left alone.
    if coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    )
    .first()
        != Some(&page)
    {
        return page;
    }
    for e in &mut report.entries {
        if e.phase < coord_consensus::Phase::Accept {
            e.payload_present = false;
        }
    }
    coord_consensus::paginate(
        &report,
        coord_types::ids::StoreInstanceId(report.replica.0),
        coord_consensus::MAX_PAGE_ENTRIES,
    )
    .remove(0)
}

/// The converse of oracle 9's negative control (task-d90, #197 review):
/// with voters' reports naming no pre-acceptance's payload present, a
/// selection leaves out a command a quorum decided, and the check says so.
#[test]
fn row_1_fails_when_reports_hide_counted_payloads() {
    let knobs = Knobs {
        hide_preaccepted_payloads: true,
        ..Knobs::row(1)
    };
    let found = first_failure_with(3, knobs, "left out")
        .or_else(|| first_failure_with(5, knobs, "left out"));
    println!("row 1 with pre-acceptances' payloads hidden: {found:?}");
    assert!(
        found.as_deref().is_some_and(|f| f.contains("left out")),
        "no seed of row 1 failed the converse of oracle 9 with payloads hidden: {found:?}"
    );
    // Nor do such reports remember what was decided fast (task-d142).
    if cfg!(debug_assertions) {
        let found = first_failure_with(3, knobs, "don't remember");
        println!("row 1 with pre-acceptances' payloads hidden: {found:?}");
        assert!(
            found.is_some(),
            "every report met `H(reports)` with payloads hidden"
        );
    }
}

/// The first seed at which `knobs` fail, at `n` voters, with the failure.
fn first_failure(n: u8, knobs: Knobs) -> Option<String> {
    first_failure_with(n, knobs, "")
}

/// The first seed at which `knobs` fail, at `n` voters, with a failure
/// that says `what`.
fn first_failure_with(n: u8, knobs: Knobs, what: &str) -> Option<String> {
    (0..NEGATIVE_CONTROL_SEEDS).find_map(|seed| {
        quietly(|| Sim::new(n, knobs, seed).run())
            .err()
            .map(|e| format!("seed {seed}: {}", panic_text(&*e)))
            .filter(|f| f.contains(what))
    })
}

/// Row 19's negative control (task-d90, point 2): with the machines
/// counting executions durable as they are taken, a voter forgets a
/// command by what it executed in memory, and some seed fails.
#[test]
fn row_19_fails_when_a_voter_forgets_by_its_executions_in_memory() {
    let knobs = Knobs {
        count_in_memory: true,
        ..Knobs::row(19)
    };
    let found = first_failure(3, knobs).or_else(|| first_failure(5, knobs));
    println!("row 19 counting in memory: {found:?}");
    assert!(
        found.is_some(),
        "no seed of row 19 failed with executions counted in memory"
    );
}

/// A seed kept because it once failed.
#[derive(Deserialize)]
struct Kept {
    row: u8,
    voters: u8,
    seed: u64,
    /// Whether the seed found it with catch-up on (task-d71); absent, as
    /// the environment says.
    #[serde(default)]
    catch_up: Option<bool>,
    /// The loss of acknowledgements to followers it found it under, in
    /// parts per million (task-d78); absent, as the row and the
    /// environment say.
    #[serde(default)]
    peer_ack_loss: Option<u32>,
    /// Whether it found it with task-d98's early proposals; absent, not.
    #[serde(default)]
    early: bool,
    /// Whether a failed batch failed the queue behind it (#197 review);
    /// absent, as the row says.
    #[serde(default)]
    fail_queue: Option<bool>,
    /// Whether it found it with storage steps (`Knobs::storage_steps`);
    /// absent, not.
    #[serde(default)]
    storage_steps: bool,
    /// The frame budget it found it with (`Knobs::frames`); absent, the
    /// row's.
    #[serde(default)]
    frames: Option<u32>,
    /// The share of commands answered on a release alone it found it
    /// with (`Knobs::answer_on_release`); absent, the row's.
    #[serde(default)]
    answer_on_release: Option<u32>,
    /// The share of marked commands relayed it found it with
    /// (`Knobs::relay`); absent, the row's.
    #[serde(default)]
    relay: Option<u32>,
    /// The share of commands a donor withheld the record of
    /// (`Knobs::forget_rows`); absent, none.
    #[serde(default)]
    forget_rows: Option<u32>,
    /// Whether every donor withheld it (`Knobs::forget_everywhere`);
    /// absent, one donor.
    #[serde(default)]
    forget_everywhere: bool,
    /// The page size (`Knobs::page`); absent, the row's.
    #[serde(default)]
    page: Option<usize>,
    /// The chances it found it with, in parts per million, of a message
    /// held back until a later ballot, of a campaign and of a crash
    /// (`Knobs::hold`, `Knobs::campaign`, `Knobs::crash`: task-d119's
    /// targeted schedule); absent, the row's.
    #[serde(default)]
    hold: Option<u32>,
    #[serde(default)]
    campaign: Option<u32>,
    #[serde(default)]
    crash: Option<u32>,
    /// Whether it found it with each voter's store fenced at its promises
    /// (`Knobs::fence`); absent, not. Every seed kept before the fence was
    /// found without it, and runs as it was found.
    #[serde(default)]
    fence: bool,
    /// Whether it found it with task-d121's rule on
    /// (`Knobs::decide_nothing`); absent, as the environment says
    /// (`PROTOCOL_SIM_DECIDE_NOTHING`).
    #[serde(default)]
    decide_nothing: Option<bool>,
    /// What it found, for the reader.
    #[allow(dead_code)]
    found: String,
}

impl Kept {
    /// The seed run as it was found: as [`run_kept`] runs it, and with
    /// storage steps and the frame budget it was found under, as
    /// `rows_with_storage_steps_learn_once_a_step` runs its rows.
    fn run(&self) -> Result<Stats, String> {
        let mut knobs = kept_knobs(self.row, self.early, self.peer_ack_loss, self.fail_queue);
        if self.storage_steps {
            knobs.storage_steps = true;
        }
        if let Some(frames) = self.frames {
            knobs.frames = frames;
        }
        if let Some(share) = self.answer_on_release {
            knobs.answer_on_release = share;
        }
        if let Some(share) = self.relay {
            knobs.relay = share;
        }
        if let Some(share) = self.forget_rows {
            knobs.forget_rows = share;
        }
        if self.forget_everywhere {
            knobs.forget_everywhere = true;
        }
        if let Some(page) = self.page {
            knobs.page = page;
        }
        if let Some(hold) = self.hold {
            knobs.hold = hold;
        }
        if let Some(campaign) = self.campaign {
            knobs.campaign = campaign;
        }
        if let Some(crash) = self.crash {
            knobs.crash = crash;
        }
        knobs.fence = self.fence.into();
        if self.decide_nothing.is_some() {
            knobs.decide_nothing = self.decide_nothing;
        }
        run_knobs(self.voters, knobs, self.seed, self.catch_up)
    }
}

#[test]
fn every_kept_seed_passes() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/fixtures/protocol_sim/seeds.json"
    );
    let kept: Vec<Kept> = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let failures: Vec<String> = kept.iter().filter_map(|k| k.run().err()).collect();
    assert_none_failed(&failures);
}

/// `PROTOCOL_SIM_ONE=row,voters,seed` runs that one seed, with
/// `PROTOCOL_SIM_TRACE=1` for its trace. Without it, nothing runs.
#[test]
fn one_seed_from_the_environment() {
    let Ok(spec) = std::env::var("PROTOCOL_SIM_ONE") else {
        return;
    };
    let v: Vec<u64> = spec.split(',').map(|x| x.trim().parse().unwrap()).collect();
    let mut knobs = row_knobs(v[0] as u8);
    // `PROTOCOL_SIM_EARLY=1` runs it with task-d98's early proposals, as
    // rows 1 and 2 also run; `=fast-set` as row 18's negative control.
    match std::env::var("PROTOCOL_SIM_EARLY").as_deref() {
        Ok("fast-set") => knobs.early_to_fast_set = true,
        Ok(_) => knobs = knobs.with_early(),
        Err(_) => {}
    }
    // `PROTOCOL_SIM_SCALE=commands,steps` shortens the run, as a model
    // trace check takes it (task-d135).
    if let Ok(scale) = std::env::var("PROTOCOL_SIM_SCALE") {
        let s: Vec<u32> = scale
            .split(',')
            .map(|x| x.trim().parse().unwrap())
            .collect();
        knobs.commands = u64::from(s[0]);
        knobs.steps = s[1];
    }
    let stats = Sim::new(v[1] as u8, knobs, v[2]).run();
    println!("{stats:?}");
}

/// `PROTOCOL_SIM_RANGE=row,voters,from,to` runs those seeds and says
/// what task-d119's note counts, summed: campaigns given up as `Behind`,
/// and on a command no voter had executed; possible-fast candidates
/// dropped behind a command no report holds and the candidate doesn't
/// hold decided, and the runs with any; and selections bound with a
/// candidate dropped behind a command no report holds and the new
/// leader holds decided (one it doesn't hold decided fails the run).
/// For task-d121's C0 it also says which `Behind` give-ups had a
/// selection that dropped a candidate behind such a command
/// (`behind_undecided`), how many campaigns followers rejected as
/// `HalfInitialized`, and, with `PROTOCOL_SIM_HOLDERS_GONE`, the runs
/// that reached the mark, never led after it, and had every give-up
/// after it kept off the rule by condition 5. A seed that fails adds
/// nothing to the counters: it is listed with the failures instead. If
/// it had reached the mark, its failure says what followed the mark,
/// and the runs that failed after the mark are counted under their own
/// label beside the marked ones, so the stalls the oracle fails (seeds
/// 281, 338 and 2971) are seen as stalls. The test still fails.
/// The loss of acknowledgements to followers and catch-up are the
/// environment's, as in a sweep; `PROTOCOL_SIM_HOLD`, `PROTOCOL_SIM_CAMPAIGN` and
/// `PROTOCOL_SIM_CRASH` (parts per million) set those chances where the
/// note's targeted runs did. Without it, nothing runs.
#[test]
fn seeds_from_the_environment() {
    let Ok(spec) = std::env::var("PROTOCOL_SIM_RANGE") else {
        return;
    };
    let v: Vec<u64> = spec.split(',').map(|x| x.trim().parse().unwrap()).collect();
    let (row, n) = (v[0] as u8, v[1] as u8);
    let mut knobs = row_knobs(row);
    let chance = |name: &str| std::env::var(name).ok().and_then(|s| s.parse::<u32>().ok());
    if let Some(hold) = chance("PROTOCOL_SIM_HOLD") {
        knobs.hold = hold;
    }
    if let Some(campaign) = chance("PROTOCOL_SIM_CAMPAIGN") {
        knobs.campaign = campaign;
    }
    if let Some(crash) = chance("PROTOCOL_SIM_CRASH") {
        knobs.crash = crash;
    }
    // `PROTOCOL_SIM_HOLDERS_GONE=1` destroys the holders, `=0` only marks
    // the moment (`Knobs::holders_gone`); each run that reaches it says
    // what followed.
    if let Ok(gone) = std::env::var("PROTOCOL_SIM_HOLDERS_GONE") {
        knobs.holders_gone = Some(gone == "1");
    }
    let mut totals = Stats::default();
    let mut failures = Vec::new();
    // Task-d121's C0: runs that reached the mark, the ones that never led
    // after it (a permanent stall where the holders were destroyed), and
    // of those the ones where every campaign given up as `Behind` after
    // it had a selection condition 5 keeps the rule off.
    let (mut marked, mut stalled, mut kept) = (0u32, 0u32, 0u32);
    // The same, for runs the oracle failed after the mark.
    let (mut failed_marked, mut failed_stalled, mut failed_kept) = (0u32, 0u32, 0u32);
    // What followed the mark, and whether the run is a stall condition 5
    // keeps the rule off.
    let after_the_mark = |s: &Stats| {
        s.gone_on.map(|on| {
            let stall = !s.led_after_gone;
            let keeps = stall
                && s.behind_after_gone > 0
                && s.behind_after_gone_undecided == s.behind_after_gone;
            let line = format!(
                "holders of {} gone (mask {:b}), led after {}, \
                 behind after {} ({} on it, {} with an undecided drop), \
                 boots after {}, selected as nothing {} (carried {}), executed as nothing {}, \
                 served as nothing {}, healed {}, probe committed in {:?} rounds",
                short(&on),
                s.gone,
                s.led_after_gone,
                s.behind_after_gone,
                s.behind_after_gone_on_it,
                s.behind_after_gone_undecided,
                s.boots_after_gone,
                s.nothing_selected,
                s.nothing_carried,
                s.nothing_executed,
                s.nothing_served,
                s.healed,
                s.probe_rounds
            );
            (stall, keeps, line)
        })
    };
    for seed in v[2]..v[3] {
        match run_knobs_keeping(n, knobs, seed, None) {
            Ok(s) => {
                if let Some((stall, keeps, line)) = after_the_mark(&s) {
                    marked += 1;
                    stalled += u32::from(stall);
                    kept += u32::from(keeps);
                    println!("seed {seed}: {line}");
                }
                totals.behind += s.behind;
                totals.behind_unexecuted += s.behind_unexecuted;
                totals.behind_undecided += s.behind_undecided;
                totals.behind_unexecuted_undecided += s.behind_unexecuted_undecided;
                totals.report_waits += s.report_waits;
                totals.commit_dependency_refusals += s.commit_dependency_refusals;
                totals.held_for_execution += s.held_for_execution;
                totals.half_initialized += s.half_initialized;
                totals.unreported_drops += s.unreported_drops;
                totals.unreported_drop_runs += s.unreported_drop_runs;
                totals.bound_unreported += s.bound_unreported;
                totals.fenced += s.fenced;
                totals.nothing_selected += s.nothing_selected;
                totals.nothing_carried += s.nothing_carried;
                totals.nothing_executed += s.nothing_executed;
                totals.nothing_kept_by_drop += s.nothing_kept_by_drop;
            }
            Err(failed) => {
                let (e, s) = *failed;
                match after_the_mark(&s) {
                    Some((stall, keeps, line)) => {
                        failed_marked += 1;
                        failed_stalled += u32::from(stall);
                        failed_kept += u32::from(keeps);
                        failures.push(format!("{e}; after the mark: {line}"));
                    }
                    None => failures.push(e),
                }
            }
        }
    }
    println!(
        "row {row} at {n} voters, seeds {}..{}: behind {} (on a command no voter executed {}; \
         with an undecided drop {}, of those on a command no voter executed {}), \
         report waits {}, refused on a COMMIT entry's re-proposed dependency {}, \
         Syncs held behind an execution {}, half-initialized {}, unreported drops {} in {} runs, bound past an unreported dependency held decided {}, \
         fenced {}, selected as nothing {} (carried {}), executed as nothing {}, \
         kept off the rule by a drop {}, failed {}",
        v[2],
        v[3],
        totals.behind,
        totals.behind_unexecuted,
        totals.behind_undecided,
        totals.behind_unexecuted_undecided,
        totals.report_waits,
        totals.commit_dependency_refusals,
        totals.held_for_execution,
        totals.half_initialized,
        totals.unreported_drops,
        totals.unreported_drop_runs,
        totals.bound_unreported,
        totals.fenced,
        totals.nothing_selected,
        totals.nothing_carried,
        totals.nothing_executed,
        totals.nothing_kept_by_drop,
        failures.len()
    );
    if knobs.holders_gone.is_some() {
        println!(
            "row {row} at {n} voters: marked {marked}, never led after the mark {stalled}, \
             of those every `Behind` after it with an undecided drop {kept}; \
             failed after the mark {failed_marked}, never led after it {failed_stalled}, \
             of those every `Behind` after it with an undecided drop {failed_kept}"
        );
    }
    assert_none_failed(&failures);
}

/// Row 21's queue failure reaches the order `coordd`'s journal fails a
/// queue in (#197 review): a command's vote batch fails and then its
/// adoption batch behind it. Kept in `seeds.json`; the rewrite at the
/// failure, keyed on the vote batch, failed it. The seed reaches that
/// order under the row's own knobs, so it is replayed under them alone:
/// a sweep's settings in the environment (answer on release, the relay,
/// frames) change the schedule, and the seed then reaches nothing.
///
/// Seed 231 stopped reaching it when a candidate began asking one
/// promised voter a batch, not all of them (the takeover gap on #98): the
/// schedule moved, and the run still passes. Seeds 3 to 7 reach it now,
/// and the first is kept.
#[test]
fn row_21_fails_a_commands_vote_and_adoption_batches_in_order() {
    let knobs = Knobs {
        fail_queue: true,
        ..Knobs::row(21)
    };
    let stats = run_knobs(3, knobs, 3, Some(true)).unwrap();
    assert!(stats.queue_orders > 0, "{stats:?}");
}

/// Seeds 880 and 9857 (task-d121, traced on #312): row 10 at three
/// voters under the targeted schedule, with no catch-up. With the rule
/// off, a command one voter pre-accepted is missing from both reports
/// the selection counts, task-d120's wait does not bring that voter's
/// report in, and the campaign gives up as `Behind` on it, a command no
/// voter executed. Under the rule no campaign gives up: the domain leads
/// and settles, and no selection is kept off by a drop.
///
/// The seeds were chosen when the rule decided that command as nothing.
/// Since a payload wait asks again for promises and report pages (#335,
/// `d315938c`), the rule's run sends more and its schedule parts from
/// the control's early (seed 880: at step 608, a `NewLeader` sent again
/// during an earlier wait). The command is then re-proposed with its
/// payload and executed, not decided as nothing. No seed of 0 to 1,999
/// at this row decides a nothing with the rule where the control gives
/// up: a nothing takes its holders gone, as in
/// `a_dependency_whose_only_holder_is_destroyed_is_decided_as_nothing_and_the_survivors_lead`.
/// A voter that catches up past a command executed as nothing reads the
/// order its donor executed (task-d121's C5b). Row 10 at three voters,
/// with catch-up, the rule on and node 0, the only holder of a command,
/// destroyed: the voters left decide it as nothing and lead, and a voter
/// behind pulls the commands after it from the other. Each pulled result
/// must be the one the puller computes for itself.
///
/// With a donor whose page reads the order with the nothings in it, as
/// it did before `c289ee61`, seeds 681, 702 and 1099 fail here as a
/// catch-up divergence: of the seeds 0 to 1,499 that destroy node 0, these
/// three alone. Each pulls a nothing in a page. Seed 942, which first
/// showed it with 702, no longer reaches the mark since a donor that can
/// show no command sends no page, as `coordd`'s doesn't (Astra on #336),
/// and 254 since a follower casts no fast vote before its whole Sync is
/// installed (task-d150).
#[test]
fn a_voter_catching_up_past_a_nothing_reads_the_order_its_donor_executed() {
    for seed in [681, 702, 1099] {
        let stats = run_knobs(3, holders_gone_knobs(true, true), seed, Some(true))
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(stats.gone, 0b1, "seed {seed}: {stats:?}");
        assert!(stats.nothing_executed > 0, "seed {seed}: {stats:?}");
        assert!(
            stats.led_after_gone && stats.healed,
            "seed {seed}: {stats:?}"
        );
    }
}

/// The recovery check owes every decision a voter saw (Astra on #336). A
/// decision counted at a quorum that no frontend learned and no voter
/// executed, as one whose submitter was destroyed is, keeps a domain
/// that is otherwise healed from passing as healed.
#[test]
fn a_decision_no_voter_executed_keeps_the_domain_from_healing() {
    let mut sim = Sim::new(3, Knobs::row(10), 1);
    assert!(sim.healed(), "a domain that has done nothing is healed");
    let c = CommandId(Digest32([0x5d; 32]));
    sim.decide_as(c, false, || "counted at node 1".to_owned());
    assert!(!sim.healed(), "healed with a decision no voter executed");
}

/// What the frontend learned is the value the counted votes accepted
/// (Codex on #336). After a quorum learns a command with its payload, a
/// stray acknowledgement of it under the marker, which the vote set
/// refuses (`AdmissionConflict`), is no second decision of it.
#[test]
fn an_acknowledgement_the_vote_set_refuses_is_no_second_decision() {
    let mut sim = Sim::new(3, Knobs::row(10), 1);
    let b = ballot(1, 0);
    let c = CommandId(Digest32([0x5e; 32]));
    let payload = Digest32([0x11; 32]);
    sim.submitted.insert(c, payload);
    let ack = |from: u8, admission| FastAck {
        replica: r(from),
        ballot: b,
        command: c,
        deps: Vec::new(),
        paths: Vec::new(),
        path: Digest32([0; 32]),
        admission,
        seqnum: None,
    };
    sim.at_frontend(
        0,
        ProtocolMessage::LeaderReply {
            ballot: b,
            command: c,
            seqnum: 1,
            deps: Vec::new(),
            path: Digest32([0; 32]),
        },
    );
    sim.at_frontend(1, ProtocolMessage::FastAck(ack(1, payload)));
    assert!(sim.learned.contains(&c), "the fast quorum is learned");
    assert_eq!(sim.decided_as.get(&c).map(|d| d.0), Some(false));
    sim.at_frontend(
        2,
        ProtocolMessage::FastAck(ack(2, coord_consensus::commands::NOTHING_ADMISSION)),
    );
    assert_eq!(sim.decided_as.get(&c).map(|d| d.0), Some(false));
}

/// A final release of a nothing answers its caller whether or not the
/// command was marked (Astra on #336). A leader names the admission only
/// for a marked command, so an unmarked one's release of the refusal
/// carries none: the frontend knows it by the refusal's bytes under its
/// digest, as the collector does (`releases_a_nothing`). A final release
/// of another result answers no such caller.
#[test]
fn an_unmarked_commands_final_refusal_answers_its_caller() {
    use coord_core::capability::{EstablishedResult, EstablishmentEvidence, ReleasedResult};
    let release = |c: CommandId, response: Vec<u8>| {
        let established = EstablishedResult::establish(EstablishmentEvidence {
            command: c,
            epoch: ballot(1, 0).epoch,
            ballot: ballot(1, 0),
            position: ExecutionPosition::new(1).unwrap(),
            closed_predecessors: vec![],
            result_digest: digest_of(&response),
            revision: None,
            fast_path: false,
        })
        .unwrap();
        Effect::Released(ReleasedResult::from_gate(established, response, false))
    };
    let mut sim = Sim::new(3, Knobs::row(10), 1);
    // Delivered: no frontend loss while healing.
    sim.healing = true;
    let c = CommandId(Digest32([0x6a; 32]));
    assert!(!sim.marked.contains(&c));
    sim.handle(0, vec![release(c, nothing_response(&c))]);
    assert!(
        sim.refused_as_nothing.contains_key(&c),
        "the delivered refusal left its caller waiting"
    );
    assert_eq!(sim.decided_as.get(&c).map(|d| d.0), Some(true));
    // Control: a final release of another result is no refusal.
    let other = CommandId(Digest32([0x6b; 32]));
    sim.handle(0, vec![release(other, b"ok".to_vec())]);
    assert!(!sim.refused_as_nothing.contains_key(&other));
    assert!(!sim.decided_as.contains_key(&other));
}

/// A marked command's final release answers its caller as refused only
/// by the refusal's bytes under its digest, as the collector's
/// `releases_a_nothing` does: one naming the marker with another result
/// the collector holds (`ReleaseNotAnswerable`), and it is a leader's
/// wrong answer, so the run fails (Astra on #337).
#[test]
fn a_marked_commands_release_of_the_marker_answers_only_with_the_refusal() {
    use coord_core::capability::{EstablishedResult, EstablishmentEvidence, ReleasedResult};
    let release = |c: CommandId, response: Vec<u8>| {
        let established = EstablishedResult::establish(EstablishmentEvidence {
            command: c,
            epoch: ballot(1, 0).epoch,
            ballot: ballot(1, 0),
            position: ExecutionPosition::new(1).unwrap(),
            closed_predecessors: vec![],
            result_digest: digest_of(&response),
            revision: None,
            fast_path: false,
        })
        .unwrap();
        Effect::Released(
            ReleasedResult::from_gate(established, response, false)
                .with_admission(coord_consensus::commands::NOTHING_ADMISSION),
        )
    };
    let mut sim = Sim::new(3, Knobs::row(10), 1);
    // Delivered: no frontend loss while healing.
    sim.healing = true;
    let c = CommandId(Digest32([0x6c; 32]));
    sim.marked.insert(c);
    sim.submitted.insert(c, Digest32([0x01; 32]));
    sim.handle(0, vec![release(c, nothing_response(&c))]);
    assert!(
        sim.refused_as_nothing.contains_key(&c),
        "the marked caller's refusal left it waiting"
    );
    assert_eq!(sim.decided_as.get(&c).map(|d| d.0), Some(true));
    // The marker with another result: no refusal, and the run fails.
    let other = CommandId(Digest32([0x6d; 32]));
    sim.marked.insert(other);
    sim.submitted.insert(other, Digest32([0x01; 32]));
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        sim.handle(0, vec![release(other, b"ok".to_vec())]);
    }));
    let Err(why) = failed else {
        panic!("a release of the marker with another result passed");
    };
    let why = why.downcast_ref::<String>().cloned().unwrap_or_default();
    assert!(
        why.contains("under the marker with a result other than the refusal"),
        "{why}"
    );
    assert!(!sim.refused_as_nothing.contains_key(&other));
    assert!(!sim.answered.contains(&other));
}

/// Seeds 20/5/755 and 20/3/704 (testing on #312, rule on): a selection
/// from stale reports waited for a payload while a later ballot was
/// promised by a quorum, synchronized and decided a command the selection
/// re-proposes. The candidate heard that ballot's Sync, proposals and
/// commits, and still bound once the payload came: a bind that couldn't
/// win, which the oracle at selection time counted as superseded. Since
/// #390 the candidate gives the campaign up on the later leader's first
/// frame (`FollowerRejection::CampaignSuperseded`), so nothing binds
/// superseded, and every other oracle still passes. Without the rule each
/// bound before the later ballot decided, and still does.
#[test]
fn seeds_755_and_704_give_a_superseded_campaign_up_under_the_rule() {
    let runs = [(5, 755, Fence::BySeed, true), (3, 704, Fence::Off, false)];
    for (n, seed, fence, catch_up) in runs {
        let knobs = |rule: bool| Knobs {
            decide_nothing: Some(rule),
            fence,
            ..Knobs::row(20)
        };
        let ruled = run_knobs(n, knobs(true), seed, Some(catch_up)).unwrap();
        assert_eq!(ruled.superseded_binds, 0, "seed {seed}: {ruled:?}");
        assert!(ruled.superseded_campaigns > 0, "seed {seed}: {ruled:?}");
        let off = run_knobs(n, knobs(false), seed, Some(catch_up)).unwrap();
        assert_eq!(off.superseded_binds, 0, "seed {seed}: {off:?}");
    }
}

/// Seed 19/5/928 (every acknowledgement to a follower lost), without
/// catch-up and without the rule (testing on #312): the payload wait held
/// the bind of b2/0 past b3/1's decision, under either fence. Since #390
/// the candidate gives b2/0 up on hearing from b3/1's leader, and binds
/// nothing superseded.
///
/// Seed 23/5/558 stood beside it until task-d150: there node 3's own
/// durable write held the bind of b17/3 past b18/0's decision of `1083`
/// (traced). With task-d150's rule no seed of row 23 up to 18,000 reaches
/// that. A bound campaign is not given up (its row is on its way), so
/// the oracle still passes such a bind over by the one count of promises
/// (`Sim::superseded`), which the next test asks.
#[test]
fn seed_928_gives_a_superseded_campaign_up_without_the_rule() {
    for fence in [Fence::Off, Fence::On] {
        let knobs = Knobs {
            decide_nothing: Some(false),
            peer_ack_loss: 1_000_000,
            fence,
            ..Knobs::row(19)
        };
        let stats = run_knobs(5, knobs, 928, Some(false)).unwrap();
        assert_eq!(stats.superseded_binds, 0, "{fence:?}: {stats:?}");
        assert!(stats.superseded_campaigns > 0, "{fence:?}: {stats:?}");
    }
}

/// `Sim::superseded` counts durable promise rows of a later ballot of
/// the same epoch, and wants a quorum of them.
#[test]
fn a_selection_is_superseded_only_by_a_quorum_of_durable_later_promises() {
    let promise = |sim: &mut Sim, v: u8, promised: Ballot, sequence: u64| {
        let barrier = BarrierId {
            node_generation: ReplicaIncarnation::new(9).unwrap(),
            boot_id: BootId([0xee; 16]),
            sequence,
        };
        let record = coord_consensus::PromiseRecordV1 {
            promised,
            synced: ballot(0, 0),
        };
        sim.nodes[usize::from(v)]
            .storage
            .submit(coord_core::effect::PersistBatch {
                barrier,
                base: None,
                updates: vec![coord_consensus::promise_update(epoch(), &record).unwrap()],
            });
        barrier
    };
    let bound = ballot(4, 2);
    let mut sim = Sim::new(3, Knobs::row(1), 1);
    assert!(!sim.superseded(&bound));
    let first = promise(&mut sim, 0, ballot(5, 0), 1);
    sim.nodes[0].storage.complete(first);
    assert!(!sim.superseded(&bound), "one voter of three");
    let second = promise(&mut sim, 1, ballot(5, 0), 2);
    assert!(!sim.superseded(&bound), "the second promise is not durable");
    sim.nodes[1].storage.complete(second);
    assert!(sim.superseded(&bound), "two of three, durable");
    // A destroyed voter's promise row stays in its storage, and isn't
    // counted.
    sim.destroyed.insert(1);
    assert!(!sim.superseded(&bound), "one of them destroyed");
    let third = promise(&mut sim, 2, ballot(5, 0), 3);
    sim.nodes[2].storage.complete(third);
    assert!(sim.superseded(&bound), "two of three live, durable");
    sim.destroyed.clear();
    assert!(
        !sim.superseded(&ballot(5, 0)),
        "a promise of the bound ballot itself"
    );
    assert!(
        !sim.superseded(&ballot(6, 1)),
        "promises below the bound ballot"
    );
    // A promise of another epoch isn't ordered against the bound ballot.
    let mut sim = Sim::new(3, Knobs::row(1), 1);
    let first = promise(&mut sim, 0, ballot(5, 0), 1);
    sim.nodes[0].storage.complete(first);
    let later = Ballot {
        epoch: ConfigurationEpoch::new(2).unwrap(),
        ..ballot(9, 1)
    };
    let second = promise(&mut sim, 1, later, 2);
    sim.nodes[1].storage.complete(second);
    assert!(
        !sim.superseded(&bound),
        "one later promise of the bound epoch"
    );
}

/// Seeds 8770 and 10776 (row 10, three voters, task-d119's targeted
/// schedule, no catch-up): without the rule each gives a campaign up as
/// `Behind` on a command no voter executed. With the rule neither gives
/// up, and neither decides a nothing (lead on #336): where its selection
/// would decide the command as nothing, the campaign first waits
/// task-d120's bound for the payload's holders, and the command commits
/// with its payload. No selection that leads decides a nothing.
///
/// 8770 took the place of 3509, whose campaigns run in another order since
/// task-d179 ends the wait on a voter ahead: without the rule it no longer
/// gives one up on such a command.
#[test]
fn seeds_8770_and_10776_lead_under_the_rule_where_they_gave_up_as_behind() {
    let knobs = |rule: bool| Knobs {
        peer_ack_loss: 750_000,
        hold: 160_000,
        campaign: 12_000,
        crash: 5_000,
        decide_nothing: Some(rule),
        ..Knobs::row(10)
    };
    for seed in [8770, 10776] {
        let ruled = run_knobs(3, knobs(true), seed, Some(false)).unwrap();
        assert_eq!(ruled.behind, 0, "seed {seed}: {ruled:?}");
        assert!(ruled.healed, "seed {seed}: {ruled:?}");
        assert_eq!(ruled.nothing_kept_by_drop, 0, "seed {seed}: {ruled:?}");
        assert_eq!(ruled.nothing_selected, 0, "seed {seed}: {ruled:?}");
        assert_eq!(ruled.nothing_executed, 0, "seed {seed}: {ruled:?}");
        assert!(ruled.report_waits > 0, "seed {seed}: {ruled:?}");
        let off = run_knobs(3, knobs(false), seed, Some(false)).unwrap();
        assert!(off.behind_unexecuted > 0, "seed {seed}: {off:?}");
        assert_eq!(off.nothing_executed, 0, "seed {seed}: {off:?}");
    }
}

/// Under task-d121's rule a selection that waits for a payload is made again,
/// once the last report arrives or once the wait for it ends. The premises of
/// the whole-system proof are asked of the one that takes its place too, both
/// ways (Astra on #463).
#[cfg(debug_assertions)]
#[test]
fn a_selection_made_again_is_held_to_the_premises_too() {
    let mut failures = Vec::new();
    let (mut replaced, mut at_timer) = (0usize, 0usize);
    for row in [2u8, 17] {
        let knobs = Knobs {
            decide_nothing: Some(true),
            ..row_knobs(row)
        };
        for n in [3u8, 5] {
            for seed in 0..seeds() {
                match run_knobs(n, knobs, seed, None) {
                    Ok(stats) => {
                        replaced += stats.replaced;
                        at_timer += stats.replaced_at_timer;
                    }
                    Err(e) => failures.push(e),
                }
            }
        }
    }
    println!("made again {replaced}, of them as the wait ended {at_timer}");
    assert_none_failed(&failures);
    assert!(at_timer > 0, "none was made again as the wait ended");
    assert!(
        replaced > at_timer,
        "none was made again as a report arrived"
    );
}

/// A selection made again as the last report arrives can bind and win before
/// the budgets are next checked: the winner's budget covers it all the same,
/// which `Sim::convert` asserts of every win (Astra on #487).
#[test]
fn a_selection_that_wins_at_once_is_counted() {
    let knobs = Knobs {
        decide_nothing: Some(true),
        ..row_knobs(2)
    };
    run_knobs(5, knobs, 56, None).unwrap();
}

/// A leader's proposal can be durable before its acceptance (task-d89): only
/// the batch that has the acceptance counts as its adoption.
#[test]
fn a_leaders_adoption_counts_once_its_acceptance_is_durable() {
    let mut sim = Sim::new(3, Knobs::row(1), 1);
    let b = ballot(0, 0);
    let (c, on) = (
        CommandId(Digest32([0x6c; 32])),
        CommandId(Digest32([0x6d; 32])),
    );
    let facts = Digest32([0x01; 32]);
    let record = |phase| {
        let record = CommandRecord {
            phase,
            deps: vec![on],
            keys: Vec::new(),
            payload: Some(facts),
            paths: Vec::new(),
            synced_seq: None,
            path: Digest32([0x02; 32]),
        };
        coord_consensus::dependency_update(b.epoch, &c, &record).unwrap()
    };
    let proposal = coord_consensus::ProposalRecordV1 {
        ballot: b,
        seqnum: 1,
        deps: vec![on],
        path: Digest32([0x02; 32]),
    };
    let proposed = coord_consensus::proposal_update(b.epoch, &c, &proposal).unwrap();
    let batches = [
        vec![record(Phase::PreAccept), proposed],
        vec![record(Phase::Accept)],
    ];
    let votes = |sim: &Sim| {
        let set = sim.votes_cast.get(&(0, r(0), c, facts));
        set.map(|set| (set.proposal().is_some(), set.adopted_by(&r(0))))
    };
    let expected = [Some((true, false)), Some((true, true))];
    for (k, updates) in batches.into_iter().enumerate() {
        let before = votes(&sim);
        let barrier = BarrierId {
            node_generation: ReplicaIncarnation::new(1).unwrap(),
            boot_id: BootId([9; 16]),
            sequence: k as u64 + 1,
        };
        sim.handle(
            0,
            vec![Effect::Persist(coord_core::effect::PersistBatch {
                barrier,
                base: None,
                updates,
            })],
        );
        assert_eq!(votes(&sim), before, "batch {k} is only submitted");
        while !sim.nodes[0].journal.is_empty() {
            sim.complete(0);
        }
        assert_eq!(votes(&sim), expected[k], "batch {k} is durable");
    }
}

/// What `in_one_order` asks: a chain fits, with a command proposed again
/// anywhere in it, and two entries that neither waits on the other don't.
#[test]
fn a_selection_fits_in_one_order_only_as_a_chain() {
    let c = |i: u8| CommandId(Digest32([i; 32]));
    let selects = |entries: &[(u8, &[u8])], again: &[u8]| {
        let entry = |(i, deps): &(u8, &[u8])| SyncEntry {
            command: c(*i),
            phase: coord_consensus::Phase::Accept,
            deps: deps.iter().map(|d| c(*d)).collect(),
            path: Digest32([0; 32]),
            paths: Vec::new(),
            seqnum: 0,
            admission: None,
        };
        SyncDecision {
            ballot: ballot(2, 1),
            source_ballot: ballot(1, 0),
            entries: entries.iter().map(|e| (c(e.0), entry(e))).collect(),
            reproposed: again.iter().map(|i| c(*i)).collect(),
            counted: BTreeMap::new(),
            nothing: BTreeSet::new(),
        }
    };
    let fits = |entries: &[(u8, &[u8])], again: &[u8], executed: &[u8]| {
        let decision = selects(entries, again);
        // Each after the one before it.
        let after: Vec<BTreeSet<CommandId>> = (0..executed.len())
            .map(|k| executed[..k].last().map(|i| c(*i)).into_iter().collect())
            .collect();
        let ran: Vec<_> = executed.iter().map(|i| c(*i)).zip(&after).collect();
        in_one_order(&decision, &ran)
    };
    // What it executed is in one order itself, each command once.
    let none = |ran: &[(u8, &[u8])]| {
        let deps: Vec<BTreeSet<CommandId>> = ran
            .iter()
            .map(|(_, deps)| deps.iter().map(|d| c(*d)).collect())
            .collect();
        let ran: Vec<_> = ran.iter().map(|(i, _)| c(*i)).zip(&deps).collect();
        in_one_order(&selects(&[], &[]), &ran)
    };
    assert!(none(&[(8, &[]), (9, &[8])]));
    assert!(!none(&[(8, &[9]), (9, &[8])]));
    assert!(!none(&[(8, &[]), (9, &[])]));
    assert!(!none(&[(8, &[]), (9, &[8]), (8, &[9])]));
    assert!(fits(&[], &[], &[]));
    assert!(fits(&[(1, &[9]), (2, &[1]), (3, &[2])], &[], &[9]));
    assert!(fits(&[(1, &[9]), (2, &[1, 5]), (3, &[2])], &[5], &[9]));
    // After a gap, whichever is next has to follow it alone.
    assert!(fits(&[(1, &[5]), (2, &[6])], &[5, 6], &[]));
    assert!(!fits(&[(1, &[5]), (2, &[5])], &[5], &[]));
    // Side by side, one after the other but not directly, and in a cycle.
    assert!(!fits(&[(1, &[9]), (2, &[9])], &[], &[9]));
    assert!(!fits(&[(1, &[9]), (2, &[1]), (3, &[1])], &[], &[9]));
    assert!(!fits(&[(1, &[2]), (2, &[1])], &[], &[]));
    // The first goes on from the last that the candidate executed.
    assert!(fits(&[(1, &[8, 9])], &[], &[8, 9]));
    assert!(!fits(&[(1, &[])], &[], &[9]));
    assert!(!fits(&[(1, &[8])], &[], &[8, 9]));
    assert!(fits(&[(1, &[5])], &[5], &[9]));
    // An entry of what the candidate executed is what it executed.
    assert!(fits(&[(9, &[8]), (1, &[9])], &[], &[8, 9]));
    assert!(!fits(&[(9, &[])], &[], &[8, 9]));
    // What is neither carried, executed nor proposed again leaves a gap.
    assert!(!fits(&[(1, &[7])], &[], &[]));
}
