//! task-d116, part 2: the bounded restart read (design Section 17.18,
//! point 1).
//!
//! A restarted follower forgets nearly every command it ever executed:
//! it keeps the records not executed, the last `capacity` it executed,
//! and each key's latest commands. `read_protocol_kept` reads only those,
//! with every executed identity, where `read_protocol` reads every
//! decided record there is. These tests hold the bounded read to the full
//! one where it matters: the follower each builds (`recover_follower`,
//! what coordd builds) is the same machine. And they hold it to what it
//! hands over: the pending records, the window's, and each key's tails
//! below the window with only the keys whose tails name them, counted.
//!
//! Both stores: the journaled one reads the tails the recovery map keeps
//! (part 1), the worker, which has no map, folds them from `decided_v1`.

use std::collections::{BTreeMap, BTreeSet};

use coord_consensus::rows::{dependency_delete, dependency_update, payload_update};
use coord_consensus::{
    BallotConfiguration, CommandRecord, ConfigurationIdentity, Follower, FollowerConfig,
    NOTHING_ADMISSION, PayloadRecordV1, Phase, ReplicaRole,
};
use coord_core::effect::{BarrierId, BootId, PeerId, PersistBatch, StoreUpdate};
use coord_core::outbox::BarrierAllocator;
use coord_journal_api::stream::ShardId;
use coord_storage::journaled::{JournalLimits, JournaledStore, Submission, TransitionKind};
use coord_storage::protocol::{
    RecoveredProtocol, read_protocol, read_protocol_kept, recover_follower,
};
use coord_storage::views::ViewBudget;
use coord_storage::{GroupLimits, StoreWorker};
use coord_store_testkit::journal::ModelJournal;
use coord_store_testkit::model::ModelEngine;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::{CommandId, RetryKey};

const CLUSTER: ClusterId = ClusterId([0x11; 16]);
const REPLICA: ReplicaId = ReplicaId([0x22; 16]);
const A: DomainId = DomainId([0xa1; 16]);
/// The follower's table capacity: the window.
const CAPACITY: usize = 6;
/// The keys the workload shares; `x`, `y` and `old` are the example's.
const KEYS: [&[u8]; 4] = [b"a", b"b", b"c", b"d"];

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

fn epoch() -> ConfigurationEpoch {
    ConfigurationEpoch::new(1).unwrap()
}

fn ballot() -> Ballot {
    Ballot {
        epoch: epoch(),
        number: 1,
        leader: REPLICA,
    }
}

fn shard() -> ShardId {
    ShardId::new(0).unwrap()
}

fn boot(n: u8) -> BootId {
    BootId([n; 16])
}

fn retry_key(sequence: u64) -> RetryKey {
    RetryKey {
        cluster_id: CLUSTER,
        domain_id: A,
        session_id: SessionId([0x5; 16]),
        client_instance_id: ClientInstanceId([0x6; 16]),
        request_sequence: RequestSequence::new(sequence).unwrap(),
    }
}

fn request_of(sequence: u64) -> coord_types::logical_v1::LogicalRequest {
    use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
    let mut r = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: sequence.to_be_bytes().to_vec(),
            value: vec![7],
            lease: None,
            prev_kv: false,
        }),
    );
    r.canonicalize();
    r
}

fn payload_of(sequence: u64) -> PayloadRecordV1 {
    PayloadRecordV1 {
        ack_through: 0,
        retry_key: retry_key(sequence),
        logical: postcard::to_allocvec(&request_of(sequence)).unwrap(),
        admission: None,
    }
}

fn command_of(sequence: u64) -> CommandId {
    CommandId::derive(&retry_key(sequence), &request_of(sequence)).unwrap()
}

/// A digest naming `sequence` and `salt`, so each record's paths differ.
fn digest(sequence: u64, salt: u8) -> Digest32 {
    let mut d = [salt; 32];
    d[..8].copy_from_slice(&sequence.to_be_bytes());
    Digest32(d)
}

/// The store, journaled or not, under one interface.
enum Store {
    Journaled {
        store: Option<JournaledStore<ModelJournal, ModelEngine>>,
        boots: u8,
        alloc: BarrierAllocator,
    },
    Worker {
        worker: Option<StoreWorker<ModelEngine>>,
        boots: u8,
        alloc: BarrierAllocator,
    },
}

impl Store {
    fn journaled() -> Self {
        let mut store = JournaledStore::open(
            ModelJournal::new(),
            CLUSTER,
            REPLICA,
            inc(),
            boot(1),
            JournalLimits::default(),
        )
        .unwrap();
        store.attach(A, shard(), ModelEngine::new()).unwrap();
        Store::Journaled {
            store: Some(store),
            boots: 1,
            alloc: BarrierAllocator::new(inc(), boot(1)),
        }
    }

    fn worker() -> Self {
        Store::Worker {
            worker: Some(
                StoreWorker::open(ModelEngine::new(), boot(1), inc(), GroupLimits::default())
                    .unwrap(),
            ),
            boots: 1,
            alloc: BarrierAllocator::new(inc(), boot(1)),
        }
    }

    fn barrier(&mut self) -> BarrierId {
        match self {
            Store::Journaled { alloc, .. } | Store::Worker { alloc, .. } => alloc.allocate(),
        }
    }

    fn protocol(&mut self, updates: Vec<StoreUpdate>) {
        let barrier = self.barrier();
        match self {
            Store::Journaled { store, .. } => {
                let store = store.as_mut().unwrap();
                store
                    .submit(Submission {
                        domain: A,
                        ballot: ballot(),
                        kind: TransitionKind::Protocol,
                        batch: PersistBatch {
                            barrier,
                            base: None,
                            updates,
                        },
                    })
                    .unwrap();
                store.append_pending().unwrap();
            }
            Store::Worker { worker, .. } => {
                let worker = worker.as_mut().unwrap();
                worker
                    .submit(PersistBatch {
                        barrier,
                        base: None,
                        updates,
                    })
                    .unwrap();
                worker.flush().unwrap();
            }
        }
    }

    /// `command` executes at `position`, its result digested as `result`.
    fn execute(&mut self, command: &CommandId, position: u64, result: Digest32) {
        let barrier = self.barrier();
        let at = ExecutionPosition::new(position).unwrap();
        let updates =
            vec![coord_storage::retry::executed_update(command, at, None, result).unwrap()];
        match self {
            Store::Journaled { store, .. } => {
                let store = store.as_mut().unwrap();
                let base = store.application_base(A).unwrap();
                store
                    .submit(Submission {
                        domain: A,
                        ballot: Ballot {
                            epoch: base.configuration,
                            number: 1,
                            leader: REPLICA,
                        },
                        kind: TransitionKind::Application {
                            position: at,
                            revision: None,
                            result_digest: result,
                        },
                        batch: PersistBatch {
                            barrier,
                            base: Some(base),
                            updates,
                        },
                    })
                    .unwrap();
                store.append_pending().unwrap();
            }
            Store::Worker { worker, .. } => {
                let worker = worker.as_mut().unwrap();
                let base = worker.application_base();
                worker
                    .submit(PersistBatch {
                        barrier,
                        base: Some(base),
                        updates,
                    })
                    .unwrap();
                worker.flush().unwrap();
            }
        }
    }

    fn materialize(&mut self) {
        if let Store::Journaled { store, .. } = self {
            store.as_mut().unwrap().materialize().unwrap();
        }
    }

    fn restart(&mut self) {
        match self {
            Store::Journaled {
                store,
                boots,
                alloc,
            } => {
                let (journal, mut engines) = store.take().unwrap().into_parts();
                *boots += 1;
                let mut reopened = JournaledStore::open(
                    journal,
                    CLUSTER,
                    REPLICA,
                    inc(),
                    boot(*boots),
                    JournalLimits::default(),
                )
                .unwrap();
                let (_, engine) = engines.pop().unwrap();
                reopened.attach(A, shard(), engine).unwrap();
                *store = Some(reopened);
                *alloc = BarrierAllocator::new(inc(), boot(*boots));
            }
            Store::Worker {
                worker,
                boots,
                alloc,
            } => {
                let engine = worker.take().unwrap().into_engine();
                *boots += 1;
                *worker = Some(
                    StoreWorker::open(engine, boot(*boots), inc(), GroupLimits::default()).unwrap(),
                );
                *alloc = BarrierAllocator::new(inc(), boot(*boots));
            }
        }
    }

    /// The full read and the bounded one, of one view: what boot reads
    /// (the recovery cut under the journaled store, the snapshot under the
    /// worker).
    /// Also whether the view keeps the tails, or the bounded read folds
    /// them.
    fn reads(&self) -> (RecoveredProtocol, RecoveredProtocol, bool) {
        let budget = ViewBudget::default();
        match self {
            Store::Journaled { store, .. } => {
                let cut = store.as_ref().unwrap().recovery_cut(A).unwrap();
                (
                    read_protocol(&cut, epoch(), budget).unwrap(),
                    read_protocol_kept(&cut, epoch(), budget, CAPACITY).unwrap(),
                    coord_storage::tails::kept_in(&cut).unwrap(),
                )
            }
            Store::Worker { worker, .. } => {
                let gated = worker.as_ref().unwrap().reader().snapshot().unwrap();
                (
                    read_protocol(gated.view(), epoch(), budget).unwrap(),
                    read_protocol_kept(gated.view(), epoch(), budget, CAPACITY).unwrap(),
                    coord_storage::tails::kept_in(gated.view()).unwrap(),
                )
            }
        }
    }
}

/// What the rows mean: the records written, which executed where, and
/// each key's tails by the rule (design Section 17.18, point 2).
#[derive(Default)]
struct Model {
    /// Every command, by sequence.
    commands: BTreeMap<u64, CommandId>,
    /// The records not executed, in commit order.
    pending: Vec<(u64, CommandRecord)>,
    /// The decided records moved at their execution, by position.
    moved: BTreeMap<u64, (CommandId, CommandRecord)>,
    /// Each key's tails: the moved records naming it that no later one
    /// naming it depends on.
    tails: BTreeMap<Vec<u8>, BTreeSet<CommandId>>,
    /// Commands executed with no record kept (their dependency row
    /// deleted at execution), or as a decided nothing.
    deleted: BTreeSet<u64>,
    nothing: BTreeSet<u64>,
    position: u64,
    /// How many decided records the run deleted.
    stale: usize,
    /// How many checks read kept tails (`true`) and folded them.
    reads: BTreeMap<bool, usize>,
}

impl Model {
    fn record(&self, sequence: u64, keys: &[&[u8]], deps: Vec<CommandId>) -> CommandRecord {
        let nothing = self.nothing.contains(&sequence);
        CommandRecord {
            phase: Phase::Commit,
            deps,
            keys: keys.iter().map(|k| k.to_vec()).collect(),
            payload: Some(if nothing {
                NOTHING_ADMISSION
            } else {
                digest(sequence, 0x5)
            }),
            paths: keys
                .iter()
                .enumerate()
                .map(|(i, k)| (k.to_vec(), digest(sequence, 0x10 + i as u8)))
                .collect(),
            path: digest(sequence, 0x6),
            synced_seq: None,
        }
    }

    /// Commit `sequence`'s record.
    fn commit(&mut self, store: &mut Store, sequence: u64, record: CommandRecord) {
        let command = command_of(sequence);
        self.commands.insert(sequence, command);
        let mut updates = Vec::new();
        if !self.nothing.contains(&sequence) {
            updates.push(payload_update(&command, &payload_of(sequence)).unwrap());
        }
        updates.push(dependency_update(epoch(), &command, &record).unwrap());
        store.protocol(updates);
        self.pending.push((sequence, record));
    }

    /// Execute the oldest pending command.
    fn execute_next(&mut self, store: &mut Store) {
        let (sequence, record) = self.pending.remove(0);
        let command = command_of(sequence);
        self.position += 1;
        if self.deleted.contains(&sequence) {
            store.protocol(vec![dependency_delete(epoch(), &command)]);
        }
        let result = if self.nothing.contains(&sequence) {
            coord_storage::retry::decided_nothing_digest()
        } else {
            Digest32([self.position as u8; 32])
        };
        store.execute(&command, self.position, result);
        if self.deleted.contains(&sequence) {
            return;
        }
        let keys: BTreeSet<Vec<u8>> = record.keys.iter().cloned().collect();
        for key in keys {
            let tails = self.tails.entry(key).or_default();
            tails.retain(|t| !record.deps.contains(t));
            tails.insert(command);
        }
        self.moved.insert(self.position, (command, record));
    }

    /// Delete the decided record that executed at `position`, as a trim
    /// does: what it depended on may be a tail again, so the tails are
    /// folded again from the records left, and the store marks its own
    /// stale until an attach rebuilds them.
    fn delete_decided(&mut self, store: &mut Store, position: u64) {
        let (command, _) = self.moved.remove(&position).unwrap();
        store.protocol(vec![dependency_delete(epoch(), &command)]);
        self.tails.clear();
        for (command, record) in self.moved.values() {
            let keys: BTreeSet<Vec<u8>> = record.keys.iter().cloned().collect();
            for key in keys {
                let tails = self.tails.entry(key).or_default();
                tails.retain(|t| !record.deps.contains(t));
                tails.insert(*command);
            }
        }
    }

    /// What the bounded read must hand over: the pending records, the
    /// window's (the top `CAPACITY` moved), and each key's tails below the
    /// window with only the keys whose tails name them; and how many of
    /// those tails there are.
    fn handed(&self) -> (BTreeMap<CommandId, CommandRecord>, usize) {
        let mut records: BTreeMap<CommandId, CommandRecord> = self
            .pending
            .iter()
            .map(|(s, r)| (command_of(*s), r.clone()))
            .collect();
        let window: Vec<u64> = self.moved.keys().rev().take(CAPACITY).copied().collect();
        let low = window.last().copied().unwrap_or(0);
        for position in &window {
            let (command, record) = &self.moved[position];
            records.insert(*command, record.clone());
        }
        let mut below: BTreeMap<CommandId, CommandRecord> = BTreeMap::new();
        for (command, record) in self.moved.range(..low).map(|(_, moved)| moved) {
            let named: Vec<Vec<u8>> = self
                .tails
                .iter()
                .filter(|(_, t)| t.contains(command))
                .map(|(k, _)| k.clone())
                .collect();
            if named.is_empty() {
                continue;
            }
            let mut record = record.clone();
            record.keys.retain(|k| named.contains(k));
            below.insert(*command, record);
        }
        let count = below.len();
        records.extend(below);
        (records, count)
    }

    fn keys(&self) -> BTreeSet<Vec<u8>> {
        let mut keys: BTreeSet<Vec<u8>> = KEYS.iter().map(|k| k.to_vec()).collect();
        keys.extend([
            b"x".to_vec(),
            b"y".to_vec(),
            b"old".to_vec(),
            b"none".to_vec(),
        ]);
        keys
    }
}

/// Whether the bounded read handed over exactly what the model says.
fn handover_differs(bounded: &RecoveredProtocol, model: &Model) -> Option<String> {
    let (expected, count) = model.handed();
    let handed: BTreeMap<CommandId, CommandRecord> = bounded.records.iter().cloned().collect();
    if handed.len() != bounded.records.len() {
        return Some("a command handed twice".into());
    }
    if handed != expected {
        let extra: Vec<_> = handed
            .keys()
            .filter(|c| !expected.contains_key(c))
            .collect();
        let missing: Vec<_> = expected
            .keys()
            .filter(|c| !handed.contains_key(c))
            .collect();
        let changed: Vec<_> = handed
            .iter()
            .filter(|(c, r)| expected.get(c).is_some_and(|e| e != *r))
            .map(|(c, _)| c)
            .collect();
        return Some(format!(
            "records: extra {extra:?}, missing {missing:?}, changed {changed:?}"
        ));
    }
    if bounded.tails != count {
        return Some(format!("tails counted {} of {count}", bounded.tails));
    }
    None
}

fn config() -> FollowerConfig {
    let r = |i: u8| ReplicaId([i; 16]);
    let voters: BTreeSet<ReplicaId> = [REPLICA, r(1), r(2)].into();
    let genesis = Ballot {
        epoch: epoch(),
        number: 0,
        leader: r(1),
    };
    FollowerConfig {
        identity: ConfigurationIdentity {
            cluster: CLUSTER,
            domain: A,
            epoch: epoch(),
            voters: voters.clone(),
            replica: REPLICA,
            incarnation: inc(),
            store: StoreInstanceId(REPLICA.0),
            role: ReplicaRole::Voter,
        },
        quorum: BallotConfiguration::c2(epoch(), genesis, voters, [r(1), REPLICA].into()).unwrap(),
        genesis,
        frontend: PeerId {
            replica: ReplicaId([0xf0; 16]),
            incarnation: ReplicaIncarnation::ZERO,
        },
        capacity: CAPACITY,
    }
}

/// How two restored followers differ, through everything they answer
/// with about the commands and keys there are.
fn followers_differ(full: &Follower, bounded: &Follower, model: &Model) -> Vec<String> {
    let mut out = Vec::new();
    let mut check = |what: String, same: bool| {
        if !same {
            out.push(what);
        }
    };
    let (a, b) = (full.table(), bounded.table());
    let records = |t: &coord_consensus::CommandTable| {
        t.records()
            .map(|(c, r)| (*c, r.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    check("records".into(), records(a) == records(b));
    check("table length".into(), a.len() == b.len());
    let tombstones =
        |t: &coord_consensus::CommandTable| t.tombstones().iter().copied().collect::<BTreeSet<_>>();
    check("tombstones".into(), tombstones(a) == tombstones(b));
    check(
        "last executed".into(),
        a.last_executed() == b.last_executed(),
    );
    for (sequence, c) in &model.commands {
        check(
            format!("phase of {sequence}"),
            a.phase_of(c) == b.phase_of(c),
        );
        check(
            format!("forgotten {sequence}"),
            a.forgotten(c) == b.forgotten(c),
        );
        check(format!("retired {sequence}"), a.retired(c) == b.retired(c));
        check(
            format!("decided nothing {sequence}"),
            a.decided_nothing(c) == b.decided_nothing(c),
        );
        check(
            format!("undecided nothing {sequence}"),
            a.undecided_nothing(c) == b.undecided_nothing(c),
        );
        check(
            format!("accepts {sequence}"),
            a.accepts(c, &[]) == b.accepts(c, &[]),
        );
    }
    let recent: Vec<&CommandId> = model.commands.values().rev().take(3 * CAPACITY).collect();
    for first in &recent {
        for then in &recent {
            check(
                "executed before".into(),
                a.executed_before(first, then) == b.executed_before(first, then),
            );
        }
    }
    for key in model.keys() {
        let name = String::from_utf8_lossy(&key).to_string();
        check(
            format!("path head of {name}"),
            a.path_head(&key) == b.path_head(&key),
        );
        check(format!("log of {name}"), a.log(&key) == b.log(&key));
        check(
            format!("committed tails of {name}"),
            a.committed_tails(&key) == b.committed_tails(&key),
        );
        check(
            format!("conflicts of {name}"),
            a.conflicts(std::slice::from_ref(&key)) == b.conflicts(std::slice::from_ref(&key)),
        );
    }
    let ready = |t: &coord_consensus::CommandTable| t.ready().copied().collect::<Vec<_>>();
    check("ready".into(), ready(a) == ready(b));
    check(
        "next executable".into(),
        full.next_executable() == bounded.next_executable(),
    );
    check(
        "history maps".into(),
        full.history_maps() == bounded.history_maps(),
    );
    check(
        "bindings".into(),
        full.bindings_held() == bounded.bindings_held(),
    );
    let sorted = |mut v: Vec<CommandId>| {
        v.sort();
        v
    };
    check(
        "missing payloads".into(),
        sorted(full.missing_payloads()) == sorted(bounded.missing_payloads()),
    );
    check(
        "executed rows wanted".into(),
        sorted(full.executed_rows_wanted()) == sorted(bounded.executed_rows_wanted()),
    );
    out
}

/// The follower a restart builds from `recovered`.
fn restored(recovered: RecoveredProtocol) -> Follower {
    let through = recovered.frontier;
    recover_follower(config(), recovered, through)
}

/// A small deterministic generator, so a failure names its seed.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, below: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 33) % below as u64) as usize
    }
}

/// Write the example's history and then a random workload into `store`,
/// checking both reads against each other and the bounded one against
/// the model at every `check_every` commands, and return the model.
fn run(store: &mut Store, seed: u64, commands: u64, check_every: u64) -> Model {
    let mut rng = Lcg(seed);
    let mut model = Model::default();
    // The restriction example (design Section 17.18, point 2): A(x,y),
    // B(y) after A, C(y) after B. x's latest stays A, y's is C: A is
    // handed for x alone. A's identity is chosen above C's, so a read
    // that handed A with y too would make A y's latest (`restore` takes
    // the greatest member no other depends on).
    let c = 3;
    let a = (1000..).find(|s| command_of(*s) > command_of(c)).unwrap();
    let (ca, cb) = (command_of(a), command_of(2));
    let ra = model.record(a, &[b"x", b"y"], Vec::new());
    model.commit(store, a, ra);
    let rb = model.record(2, &[b"y"], vec![ca]);
    model.commit(store, 2, rb);
    let rc = model.record(c, &[b"y"], vec![cb]);
    model.commit(store, c, rc);
    // Two tails of one key: neither names the other.
    for s in [4, 5] {
        let r = model.record(s, &[b"old"], Vec::new());
        model.commit(store, s, r);
    }
    // A record with no keys.
    let r = model.record(6, &[], Vec::new());
    model.commit(store, 6, r);
    for _ in 0..6 {
        model.execute_next(store);
    }
    let mut sequence = 10;
    let mut stale = 0;
    for step in 0..commands {
        sequence += 1;
        let mut keys: Vec<&[u8]> = vec![KEYS[rng.next(KEYS.len())]];
        if rng.next(3) == 0 {
            keys.push(KEYS[rng.next(KEYS.len())]);
        }
        keys.dedup();
        // Each key's tails, most of them: a dropped one stays a tail
        // beside this command. The pending commands on the key too.
        let mut deps: BTreeSet<CommandId> = BTreeSet::new();
        for key in &keys {
            for t in model.tails.get(*key).into_iter().flatten() {
                if rng.next(4) != 0 {
                    deps.insert(*t);
                }
            }
            for (s, r) in &model.pending {
                if r.keys.iter().any(|k| k == key) {
                    deps.insert(command_of(*s));
                }
            }
        }
        // Now and then an older command, not a tail.
        if rng.next(6) == 0 && !model.moved.is_empty() {
            let at = rng.next(model.moved.len());
            deps.insert(model.moved.values().nth(at).unwrap().0);
        }
        match rng.next(10) {
            0 => {
                model.deleted.insert(sequence);
            }
            1 => {
                model.nothing.insert(sequence);
            }
            _ => {}
        }
        let record = model.record(sequence, &keys, deps.into_iter().collect());
        model.commit(store, sequence, record);
        while model.pending.len() > 3 || (!model.pending.is_empty() && rng.next(3) != 0) {
            model.execute_next(store);
        }
        // Now and then a decided record deleted, below the window or in
        // it: the tails are stale until the next attach.
        if rng.next(12) == 0 && model.moved.len() > 2 {
            let at = rng.next(model.moved.len());
            let position = *model.moved.keys().nth(at).unwrap();
            model.delete_decided(store, position);
            stale += 1;
        }
        match rng.next(8) {
            0 => store.restart(),
            1 | 2 => store.materialize(),
            _ => {}
        }
        if step % check_every == check_every - 1 {
            check(store, &mut model, &format!("seed {seed}, step {step}"));
        }
    }
    // One accepted, not committed.
    sequence += 1;
    let mut record = model.record(sequence, &[KEYS[0]], Vec::new());
    record.phase = Phase::Accept;
    model.commit(store, sequence, record);
    store.materialize();
    check(store, &mut model, &format!("seed {seed}, at the end"));
    store.restart();
    check(store, &mut model, &format!("seed {seed}, restarted"));
    model.stale = stale;
    model
}

/// The bounded read hands over what the model says, and the follower it
/// builds is the full read's.
fn check(store: &Store, model: &mut Model, what: &str) {
    let (full, bounded, kept) = store.reads();
    *model.reads.entry(kept).or_default() += 1;
    if let Some(differs) = handover_differs(&bounded, model) {
        panic!("{what}: the bounded read handed over another set: {differs}");
    }
    assert_eq!(full.identities, bounded.identities, "{what}: identities");
    assert_eq!(full.frontier, bounded.frontier, "{what}: frontier");
    assert_eq!(full.tails, 0, "{what}: the full read hands no tails");
    let differs = followers_differ(&restored(full), &restored(bounded), model);
    assert!(
        differs.is_empty(),
        "{what}: the followers differ: {differs:?}"
    );
}

#[test]
fn a_follower_restored_from_the_bounded_read_is_the_full_reads_under_the_journaled_store() {
    let (mut kept, mut folded, mut stale) = (0, 0, 0);
    for seed in 1..=12 {
        let mut store = Store::journaled();
        let model = run(&mut store, seed, 48, 6);
        assert!(
            model.moved.len() > 4 * CAPACITY,
            "the history is past the window"
        );
        kept += model.reads.get(&true).copied().unwrap_or(0);
        folded += model.reads.get(&false).copied().unwrap_or(0);
        stale += model.stale;
    }
    // Both paths of the read: the map's tails, and the fold of a store
    // whose tails a delete left stale until the next attach.
    assert!(
        kept > 50 && folded > 10 && stale > 10,
        "kept {kept}, folded {folded}, stale {stale}"
    );
}

#[test]
fn a_follower_restored_from_the_bounded_read_is_the_full_reads_under_the_worker() {
    for seed in 1..=12 {
        let mut store = Store::worker();
        let model = run(&mut store, seed, 48, 6);
        // No map: every read folds the tails.
        assert_eq!(model.reads.get(&true), None);
    }
}

/// The checks catch what they are for: a tail left out, a record that is
/// no tail handed over, and a tail handed with every key it names.
#[test]
fn the_checks_catch_a_missing_tail_an_extra_record_and_unrestricted_keys() {
    let mut store = Store::journaled();
    let model = run(&mut store, 7, 30, 30);
    let (full, bounded, _) = store.reads();
    let a = *model.commands.range(1000..).next().map(|(_, c)| c).unwrap();
    let full_follower = restored(full.clone());
    let at =
        |r: &RecoveredProtocol, c: &CommandId| r.records.iter().position(|(d, _)| d == c).unwrap();

    // A missing tail: x has no latest.
    let mut missing = bounded.clone();
    missing.records.remove(at(&missing, &a));
    assert!(handover_differs(&missing, &model).is_some());
    let differs = followers_differ(&full_follower, &restored(missing), &model);
    assert!(
        differs.iter().any(|d| d.contains("of x")),
        "a missing tail went unseen: {differs:?}"
    );

    // A tail with every key it names: A counts for y, and is its latest.
    let mut unrestricted = bounded.clone();
    let i = at(&unrestricted, &a);
    unrestricted.records[i].1.keys = vec![b"x".to_vec(), b"y".to_vec()];
    assert!(handover_differs(&unrestricted, &model).is_some());
    let differs = followers_differ(&full_follower, &restored(unrestricted), &model);
    assert!(
        differs.iter().any(|d| d.contains("of y")),
        "unrestricted keys went unseen: {differs:?}"
    );

    // tails + {R}: a record below the window that is no tail. The
    // follower may not tell (it forgets R), the hand-over does.
    let (_, (r, record)) = model
        .moved
        .iter()
        .find(|(_, (c, _))| {
            !model.tails.values().any(|t| t.contains(c))
                && !bounded.records.iter().any(|(d, _)| d == c)
        })
        .unwrap();
    let mut extra = bounded.clone();
    extra.records.push((*r, record.clone()));
    assert!(handover_differs(&extra, &model).is_some());
}

/// A durable Sync, resumed at the restart, naming a command executed
/// below the window that is no tail (#420 review): the bounded read hands
/// no record of it, so the resumed selection queued it as not installed,
/// and the follower held it as unexecuted work and asked for its payload
/// for good. Restored, the follower is the full read's: nothing pending,
/// nothing asked.
fn a_resumed_sync_naming_history(mut store: Store, seed: u64) {
    use coord_consensus::recovery::{SyncDecision, SyncEntry};
    use coord_consensus::rows::{PromiseRecordV1, SyncRecordV1, promise_update, sync_update};
    use coord_core::{DeterministicMachine, Event};

    let mut model = run(&mut store, seed, 40, 40);
    let (_, bounded, _) = store.reads();
    let handed: BTreeSet<CommandId> = bounded.records.iter().map(|(c, _)| *c).collect();
    let (below, record) = model
        .moved
        .values()
        .find(|(c, _)| !handed.contains(c) && !model.tails.values().any(|t| t.contains(c)))
        .cloned()
        .expect("an executed command below the window that is no tail");
    let (window, window_record) = model.moved.values().next_back().cloned().unwrap();
    let synced = Ballot {
        epoch: epoch(),
        number: 2,
        leader: ReplicaId([1; 16]),
    };
    let entry = |command: CommandId, record: &CommandRecord| SyncEntry {
        command,
        phase: Phase::Commit,
        deps: record.deps.clone(),
        path: record.path,
        paths: record.paths.clone(),
        seqnum: 1,
        admission: record.payload,
    };
    let decision = SyncDecision {
        ballot: synced,
        source_ballot: ballot(),
        entries: [
            (below, entry(below, &record)),
            (window, entry(window, &window_record)),
        ]
        .into(),
        reproposed: BTreeSet::new(),
        counted: BTreeMap::new(),
        nothing: BTreeSet::new(),
    };
    store.protocol(vec![
        promise_update(
            epoch(),
            &PromiseRecordV1 {
                promised: synced,
                synced,
            },
        )
        .unwrap(),
        sync_update(epoch(), &SyncRecordV1 { decision }).unwrap(),
    ]);
    store.materialize();
    store.restart();
    check(&store, &mut model, &format!("seed {seed}, a resumed Sync"));
    let (full, bounded, _) = store.reads();
    assert_eq!(full.syncs.len(), 1, "the Sync is read");
    assert_eq!(bounded.syncs, full.syncs, "both reads hand the Sync");
    assert!(!bounded.records.iter().any(|(c, _)| *c == below));
    let (mut full, mut bounded) = (restored(full), restored(bounded));
    for follower in [&mut full, &mut bounded] {
        follower.step(Event::Boot {
            boot_id: boot(0x77),
            incarnation: inc(),
        });
    }
    // The run's last command is accepted, not committed: both hold it.
    assert_eq!(full.holds_unexecuted(), bounded.holds_unexecuted());
    assert!(!bounded.missing_payloads().contains(&below));
    assert_eq!(full.missing_payloads(), bounded.missing_payloads());
    // Nothing is owed: every command the Sync names is executed or held
    // with its payload. Compared with each other, two followers asking
    // for the same executed command would pass.
    for (name, follower) in [("full", &mut full), ("bounded", &mut bounded)] {
        assert_eq!(
            follower.request_payloads(ReplicaId([1; 16])),
            Vec::new(),
            "the {name} read's follower asks for payloads"
        );
    }
}

/// An executed command whose decided record is gone, with its identity
/// among the last `capacity` executed (#420 review): the follower keeps it
/// as recent history, and does not ask peers for a payload it has
/// executed, whose answer it refuses as a duplicate.
fn a_recent_identity_without_its_record(mut store: Store) {
    use coord_core::{DeterministicMachine, Event};

    let mut model = Model::default();
    for sequence in 1..=8 {
        let record = model.record(sequence, &[KEYS[0]], Vec::new());
        model.commit(&mut store, sequence, record);
        model.execute_next(&mut store);
    }
    model.delete_decided(&mut store, 7);
    store.materialize();
    store.restart();
    check(&store, &mut model, "a recent identity without its record");
    let (full, bounded, _) = store.reads();
    for (name, recovered) in [("full", full), ("bounded", bounded)] {
        let mut follower = restored(recovered);
        follower.step(Event::Boot {
            boot_id: boot(0x77),
            incarnation: inc(),
        });
        assert!(!follower.holds_unexecuted(), "{name}");
        assert_eq!(follower.missing_payloads(), Vec::new(), "{name}");
        assert_eq!(
            follower.request_payloads(ReplicaId([1; 16])),
            Vec::new(),
            "the {name} read's follower asks for payloads"
        );
    }
}

#[test]
fn a_recent_identity_without_its_record_asks_for_nothing_under_the_journaled_store() {
    a_recent_identity_without_its_record(Store::journaled());
}

#[test]
fn a_recent_identity_without_its_record_asks_for_nothing_under_the_worker() {
    a_recent_identity_without_its_record(Store::worker());
}

#[test]
fn a_resumed_sync_naming_history_below_the_window_asks_for_nothing_under_the_journaled_store() {
    for seed in 1..=4 {
        a_resumed_sync_naming_history(Store::journaled(), seed);
    }
}

#[test]
fn a_resumed_sync_naming_history_below_the_window_asks_for_nothing_under_the_worker() {
    for seed in 1..=4 {
        a_resumed_sync_naming_history(Store::worker(), seed);
    }
}
