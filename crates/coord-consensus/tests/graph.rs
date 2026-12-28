//! task-21 acceptance, what the proofs leave to it: direct-set equality
//! differs from full path evidence; closure traversal counts what is left
//! and charges what it visits; backpressure refuses new work without
//! deleting unresolved acceptance; a reclaim goes in the order commands
//! executed; dependency rows round-trip. The rest is proved
//! (`proofs/README.md`, "What is proved of the graph" and "of the command
//! table"), and `proofs/retired.toml` lists the tests that checked it here.

use std::collections::BTreeSet;

use coord_consensus::{
    ClosureProgress, CommandTable, GuardViolation, InitError, Phase, RetireError, chain,
    decode_dependency, dependency_key, dependency_update, empty_path,
};
use coord_store_api::registry::Collection;
use coord_types::identity::Digest32;
use coord_types::ids::*;
use coord_types::logical_v1::{CanonicalOperation, LogicalRequest, PutOp};
use coord_types::{CommandId, RetryKey};

fn cmd(i: u8) -> CommandId {
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(u64::from(i) + 1).unwrap(),
    };
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: vec![i],
            value: vec![],
            lease: None,
            prev_kv: false,
        }),
    );
    CommandId::derive(&key, &request).unwrap()
}

fn payload(i: u8) -> Digest32 {
    Digest32([i; 32])
}

fn k(s: &str) -> Vec<Vec<u8>> {
    vec![s.as_bytes().to_vec()]
}

fn ballot(number: u64) -> Option<Ballot> {
    Some(Ballot {
        epoch: ConfigurationEpoch::new(1).unwrap(),
        number,
        leader: ReplicaId([0; 16]),
    })
}

/// A proposal of the ballot numbered `number`, as the follower adopting it
/// holds that ballot.
fn in_ballot(number: u64) -> Option<Ballot> {
    ballot(number)
}

#[test]
fn direct_set_equality_differs_from_full_path_evidence() {
    // Two replicas process x and a in different orders, then b, then c.
    // c's direct dependency set is {b} on both; its path differs.
    let (x, a, b, c) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let mut one = CommandTable::new();
    let mut two = CommandTable::new();
    for (t, order) in [(&mut one, [x, a]), (&mut two, [a, x])] {
        for c in order {
            t.initialize(c, payload(c.0.0[0]), k("key")).unwrap();
        }
    }
    let b1 = one.initialize(b, payload(3), k("key")).unwrap();
    let b2 = two.initialize(b, payload(3), k("key")).unwrap();
    assert_ne!(b1.deps, b2.deps, "b's direct deps already differ");
    let c1 = one.initialize(c, payload(4), k("key")).unwrap();
    let c2 = two.initialize(c, payload(4), k("key")).unwrap();
    assert_eq!(c1.deps, vec![b]);
    assert_eq!(c2.deps, vec![b], "equal direct dependency sets");
    assert_ne!(c1.path, c2.path, "different full paths");
    // The path is the hash chain over the ordered prefix.
    let mut expected = empty_path();
    for step in [x, a, b, c] {
        expected = chain(&expected, &step);
    }
    assert_eq!(c1.paths, vec![(b"key".to_vec(), expected)]);
    // Same order on a third replica: identical path evidence.
    let mut three = CommandTable::new();
    for step in [x, a, b, c] {
        three
            .initialize(step, payload(step.0.0[0]), k("key"))
            .unwrap();
    }
    assert_eq!(three.record(&c).unwrap().path, c1.path);
    // Multi-key evidence is independent of key listing order.
    let mut m1 = CommandTable::new();
    let mut m2 = CommandTable::new();
    let d = cmd(5);
    let i1 = m1
        .initialize(d, payload(5), vec![b"p".to_vec(), b"q".to_vec()])
        .unwrap();
    let i2 = m2
        .initialize(d, payload(5), vec![b"q".to_vec(), b"p".to_vec()])
        .unwrap();
    assert_eq!(i1.path, i2.path);
}

/// A pre-acceptance the leader never orders is let go of at the first
/// synchronization past it (task-d67), and the fast path resumes.
///
/// Before the ordered command in the follower's log, the orphan is set
/// aside at that command's synchronization, and the next command's path
/// and dependencies are the leader's. After it, as the key's latest
/// command, the orphan stays: the next command depends on it, which the
/// leader's does not, so that one is slow, and its own synchronization
/// sets the orphan aside, so the one after is fast again.
#[test]
fn an_orphan_is_set_aside_at_the_first_synchronization_past_it() {
    let (o, y, z, w) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let mut leader = CommandTable::new();
    let ly = leader.initialize(y, payload(2), k("key")).unwrap();
    let lz = leader.initialize(z, payload(3), k("key")).unwrap();
    let lw = leader.initialize(w, payload(4), k("key")).unwrap();

    // Before y.
    let mut before = CommandTable::new();
    before.initialize(o, payload(1), k("key")).unwrap();
    before.initialize(y, payload(2), k("key")).unwrap();
    before.record_leader_path(y, 0, in_ballot(0), &ly.paths);
    before
        .adopt(y, ly.deps.clone(), Some(&ly.paths), ly.path)
        .unwrap();
    assert_eq!(
        before.log(b"key").unwrap().set_aside_commands(),
        &BTreeSet::from([o])
    );
    assert_eq!(before.unordered(), (1, BTreeSet::from([o])));
    let fz = before.initialize(z, payload(3), k("key")).unwrap();
    assert_eq!((fz.deps, fz.path), (lz.deps.clone(), lz.path));
    // Its record, phase and dependencies stay.
    assert_eq!(before.phase_of(&o), Some(Phase::PreAccept));

    // After y: the key's latest.
    let mut after = CommandTable::new();
    after.initialize(y, payload(2), k("key")).unwrap();
    after.initialize(o, payload(1), k("key")).unwrap();
    after.record_leader_path(y, 0, in_ballot(0), &ly.paths);
    after
        .adopt(y, ly.deps.clone(), Some(&ly.paths), ly.path)
        .unwrap();
    assert_eq!(after.log(b"key").unwrap().pending(), &[o]);
    let fz = after.initialize(z, payload(3), k("key")).unwrap();
    assert_eq!(fz.deps, vec![o], "the next command depends on the orphan");
    assert_ne!(fz.path, lz.path);
    after.record_leader_path(z, 1, in_ballot(0), &lz.paths);
    assert_eq!(
        after.log(b"key").unwrap().set_aside_commands(),
        &BTreeSet::from([o])
    );
    after
        .adopt(z, lz.deps.clone(), Some(&lz.paths), lz.path)
        .unwrap();
    let fw = after.initialize(w, payload(4), k("key")).unwrap();
    assert_eq!((fw.deps, fw.path), (lw.deps, lw.path));
}

/// A command that executes and retires while still in the suffix is set
/// aside, with every later suffix command (task-d67): retiring it once
/// left it pending for good, and with task-d34's marker, the head off
/// every leader path for the rest of the ballot.
#[test]
fn a_command_retired_while_pending_is_set_aside() {
    let (x, y) = (cmd(1), cmd(2));
    let mut t = CommandTable::new();
    let ix = t.initialize(x, payload(1), k("key")).unwrap();
    t.initialize(y, payload(2), k("key")).unwrap();
    t.accept(x, vec![]).unwrap();
    t.commit(x).unwrap();
    t.execute(x).unwrap();
    t.retire(&x).unwrap();
    let log = t.log(b"key").unwrap();
    assert_eq!(log.pending(), &[] as &[CommandId]);
    assert_eq!(log.set_aside_commands(), &BTreeSet::from([y]));
    assert_eq!(t.path_head(b"key"), empty_path());
    assert_ne!(t.path_head(b"key"), ix.paths[0].1);
}

/// A leader synchronizes each of its own proposals as it makes it
/// (task-d68): its head is unchanged and its suffix stays empty.
#[test]
fn a_leaders_own_log_keeps_no_suffix() {
    let mut synced = CommandTable::new();
    let mut appended = CommandTable::new();
    for i in 0..10u8 {
        synced.initialize(cmd(i), payload(i), k("key")).unwrap();
        synced.synchronize_own(cmd(i), ballot(0).unwrap(), u64::from(i));
        appended.initialize(cmd(i), payload(i), k("key")).unwrap();
        assert_eq!(synced.path_head(b"key"), appended.path_head(b"key"));
    }
    assert_eq!(synced.pending_in_logs(), 0);
    assert_eq!(appended.pending_in_logs(), 10);
}

#[test]
fn closure_traversal_is_exact_and_incremental() {
    // Chain c0 <- c1 <- ... <- c9 plus a diamond: c10 depends on c9 and c3.
    let mut t = CommandTable::new();
    for i in 0..10u8 {
        t.initialize(cmd(i), payload(i), k("chain")).unwrap();
    }
    t.initialize(cmd(10), payload(10), k("chain")).unwrap();
    t.accept(cmd(10), vec![cmd(9), cmd(3)]).unwrap_err(); // c9 not accepted yet
    for i in 0..10u8 {
        t.accept(cmd(i), t.record(&cmd(i)).unwrap().deps.clone())
            .unwrap();
    }
    t.accept(cmd(10), vec![cmd(9), cmd(3)]).unwrap();
    // One-shot closure.
    let cursor = t.closure_start(cmd(10)).unwrap();
    let ClosureProgress::Complete(full) = t.closure_step(cursor, usize::MAX).unwrap() else {
        panic!("unbounded budget completes")
    };
    let expected: BTreeSet<CommandId> = (0..10u8).map(cmd).collect();
    assert_eq!(full.members, expected);
    assert_eq!(full.visits, 10, "each dependency visited exactly once");
    // Incremental: budget 3 per step, identical result.
    let mut cursor = t.closure_start(cmd(10)).unwrap();
    let mut steps = 0;
    let stepped = loop {
        steps += 1;
        match t.closure_step(cursor, 3).unwrap() {
            ClosureProgress::Continue(c) => {
                assert!(c.remaining() > 0);
                cursor = c;
            }
            ClosureProgress::Complete(done) => break done,
        }
    };
    assert_eq!(stepped.members, full.members);
    assert_eq!(stepped.visits, full.visits);
    assert!(steps >= 4, "bounded work: {steps} steps");
    // A placeholder or unknown dependency stops the traversal with its
    // identity; nothing is guessed.
    let mut u = CommandTable::new();
    u.initialize(cmd(1), payload(1), k("chain")).unwrap();
    u.expect(cmd(0)).unwrap();
    u.accept(cmd(1), vec![]).unwrap();
    u.record(&cmd(1)).unwrap();
    let mut v = u.clone();
    // Force a dependency on the placeholder through the leader's order:
    // the guard already refuses it.
    assert_eq!(
        v.accept(cmd(1), vec![cmd(0)]),
        Err(GuardViolation::DependencyUnknown { dep: cmd(0) })
    );
    assert_eq!(
        u.closure_start(cmd(0)),
        Err(GuardViolation::DependencyUnknown { dep: cmd(0) })
    );
}

/// An execution's evidence stops at what already executed: an executed
/// command's predecessors were established when it ran, so walking
/// through them again proves nothing, and the full walk visits every
/// executed record the table holds on every execution (task-d53).
#[test]
fn an_executions_closure_stops_at_what_already_executed() {
    for executed in [10u8, 200] {
        let mut t = CommandTable::new();
        for i in 0..=executed {
            t.initialize(cmd(i), payload(i), k("chain")).unwrap();
            let deps = t.record(&cmd(i)).unwrap().deps.clone();
            t.accept(cmd(i), deps).unwrap();
            t.commit(cmd(i)).unwrap();
            if i < executed {
                t.execute(cmd(i)).unwrap();
            }
        }
        let last = cmd(executed);
        let ClosureProgress::Complete(full) = t
            .closure_step(t.closure_start(last).unwrap(), usize::MAX)
            .unwrap()
        else {
            panic!("an unbounded step completes");
        };
        assert_eq!(
            full.visits,
            usize::from(executed),
            "the full walk visits every one"
        );
        let ClosureProgress::Complete(needed) = t
            .unexecuted_closure_step(t.closure_start(last).unwrap(), usize::MAX)
            .unwrap()
        else {
            panic!("an unbounded step completes");
        };
        assert_eq!(needed.members, BTreeSet::from([cmd(executed - 1)]));
        assert_eq!(needed.visits, 1, "however many executed before it");
    }
    // An unexecuted predecessor is walked through, down to what executed.
    let mut t = CommandTable::new();
    for i in 0..4u8 {
        t.initialize(cmd(i), payload(i), k("chain")).unwrap();
        let deps = t.record(&cmd(i)).unwrap().deps.clone();
        t.accept(cmd(i), deps).unwrap();
        t.commit(cmd(i)).unwrap();
    }
    t.execute(cmd(0)).unwrap();
    let ClosureProgress::Complete(needed) = t
        .unexecuted_closure_step(t.closure_start(cmd(3)).unwrap(), usize::MAX)
        .unwrap()
    else {
        panic!("an unbounded step completes");
    };
    assert_eq!(needed.members, BTreeSet::from([cmd(0), cmd(1), cmd(2)]));
    assert_eq!(needed.visits, 3);
}

#[test]
fn backpressure_refuses_new_work_without_deleting_unresolved_acceptance() {
    let mut t = CommandTable::with_capacity(3);
    for i in 0..3u8 {
        t.initialize(cmd(i), payload(i), k("key")).unwrap();
        t.accept(cmd(i), t.record(&cmd(i)).unwrap().deps.clone())
            .unwrap();
    }
    // Full: new work is refused, placeholders included; nothing accepted
    // is evicted.
    assert_eq!(
        t.initialize(cmd(3), payload(3), k("key")),
        Err(InitError::Backpressure)
    );
    assert_eq!(t.expect(cmd(4)), Err(InitError::Backpressure));
    assert_eq!(t.len(), 3);
    for i in 0..3u8 {
        assert_eq!(t.phase_of(&cmd(i)), Some(Phase::Accept));
        assert_eq!(
            t.retire(&cmd(i)),
            Err(RetireError::NotExecuted(Phase::Accept))
        );
    }
    assert_eq!(t.retire(&cmd(9)), Err(RetireError::Unknown));
    // Only executed commands free capacity; the index still names them so
    // later commands depend on them.
    t.commit(cmd(0)).unwrap();
    t.execute(cmd(0)).unwrap();
    t.retire(&cmd(0)).unwrap();
    assert_eq!(t.len(), 2);
    let i3 = t.initialize(cmd(3), payload(3), k("key")).unwrap();
    assert_eq!(i3.deps, vec![cmd(2)]);
    assert_eq!(t.len(), 3);
    // Dependency-phase prerequisites still hold after retirement: c1 is
    // accepted but not committed, so c2 cannot commit.
    assert_eq!(
        t.commit(cmd(2)),
        Err(GuardViolation::DependencyNotCommitted { dep: cmd(1) })
    );
}

#[test]
fn dependency_rows_round_trip() {
    let mut t = CommandTable::new();
    t.initialize(cmd(1), payload(1), k("key")).unwrap();
    t.initialize(cmd(2), payload(2), vec![b"key".to_vec(), b"other".to_vec()])
        .unwrap();
    t.accept(cmd(1), vec![]).unwrap();
    t.accept(cmd(2), vec![cmd(1)]).unwrap();
    let epoch = ConfigurationEpoch::new(1).unwrap();
    let record = t.record(&cmd(2)).unwrap();
    let update = dependency_update(epoch, &cmd(2), record).unwrap();
    assert_eq!(update.collection, Collection::ProtocolV1.id());
    assert_eq!(update.key, dependency_key(epoch, &cmd(2)));
    assert_eq!(update.key.len(), 41);
    assert_eq!(&update.key[..8], &epoch.to_be_bytes());
    let decoded = decode_dependency(update.value.as_ref().unwrap()).unwrap();
    assert_eq!(&decoded, record);
    assert_eq!(decoded.phase, Phase::Accept);
    assert_eq!(decoded.deps, vec![cmd(1)]);
    assert_eq!(decoded.paths.len(), 2);
    // Keys of an epoch are contiguous and distinct from the promise row.
    assert_ne!(
        dependency_key(epoch, &cmd(2)),
        coord_consensus::promise_key(epoch)
    );
    assert!(dependency_key(epoch, &cmd(1)) < dependency_key(epoch, &cmd(2)) || cmd(1) > cmd(2));
    let _ = ReplicaId([0; 16]);
}

#[test]
fn closure_steps_charge_every_edge_and_frontier_entry() {
    // c100 depends on c0..c99 directly (and each of those on nothing):
    // with a budget of one unit per step, no step may examine more than
    // one edge or frontier entry, so a wide dependency list takes as many
    // steps as it has edges instead of being expanded in one visit.
    let mut t = CommandTable::new();
    for i in 0..100u8 {
        t.initialize(cmd(i), payload(i), vec![vec![i]]).unwrap();
        t.accept(cmd(i), vec![]).unwrap();
    }
    t.initialize(cmd(100), payload(100), vec![vec![100]])
        .unwrap();
    t.accept(cmd(100), (0..100u8).map(cmd).collect()).unwrap();
    let mut cursor = t.closure_start(cmd(100)).unwrap();
    let mut steps = 0usize;
    let done = loop {
        steps += 1;
        match t.closure_step(cursor, 1).unwrap() {
            ClosureProgress::Continue(c) => cursor = c,
            ClosureProgress::Complete(done) => break done,
        }
    };
    assert_eq!(done.members.len(), 100);
    assert_eq!(done.visits, 100);
    assert!(steps >= 100, "one edge or entry per unit: {steps} steps");
    // The same traversal with a large budget spends the same total work
    // and reaches the same closure.
    let cursor = t.closure_start(cmd(100)).unwrap();
    let ClosureProgress::Complete(whole) = t.closure_step(cursor, usize::MAX).unwrap() else {
        panic!()
    };
    assert_eq!(whole.members, done.members);
    // A diamond: both branches name c0, and the second edge to it costs
    // a unit even though nothing is pushed for it.
    let mut d = CommandTable::new();
    d.initialize(cmd(0), payload(0), vec![vec![0]]).unwrap();
    d.accept(cmd(0), vec![]).unwrap();
    for i in 1..=2u8 {
        d.initialize(cmd(i), payload(i), vec![vec![i]]).unwrap();
        d.accept(cmd(i), vec![cmd(0)]).unwrap();
    }
    d.initialize(cmd(3), payload(3), vec![vec![3]]).unwrap();
    d.accept(cmd(3), vec![cmd(1), cmd(2)]).unwrap();
    let mut cursor = d.closure_start(cmd(3)).unwrap();
    let mut steps = 0usize;
    let done = loop {
        steps += 1;
        match d.closure_step(cursor, 1).unwrap() {
            ClosureProgress::Continue(c) => cursor = c,
            ClosureProgress::Complete(done) => break done,
        }
    };
    assert_eq!(done.members, BTreeSet::from([cmd(0), cmd(1), cmd(2)]));
    assert_eq!(done.visits, 3);
    // Three frontier entries taken (c1, c2, c0) and two edges examined
    // (c1 -> c0, c2 -> c0): five units, so five single-unit steps.
    assert_eq!(steps, 5, "{steps}");
}

#[test]
fn a_hot_key_keeps_working_after_its_executed_predecessor_is_retired() {
    let mut t = CommandTable::with_capacity(2);
    t.initialize(cmd(0), payload(0), k("hot")).unwrap();
    t.accept(cmd(0), vec![]).unwrap();
    t.initialize(cmd(1), payload(1), k("hot")).unwrap();
    assert_eq!(t.record(&cmd(1)).unwrap().deps, vec![cmd(0)]);
    t.accept(cmd(1), vec![cmd(0)]).unwrap();
    t.commit(cmd(0)).unwrap();
    t.execute(cmd(0)).unwrap();
    // c0 is retired while c1 still depends on it: c1 keeps seeing an
    // executed dependency and can commit, execute and be traversed.
    t.retire(&cmd(0)).unwrap();
    assert_eq!(t.phase_of(&cmd(0)), Some(Phase::Executed));
    assert!(t.tombstones().contains(&cmd(0)));
    t.commit(cmd(1)).unwrap();
    let cursor = t.closure_start(cmd(1)).unwrap();
    let ClosureProgress::Complete(closure) = t.closure_step(cursor, usize::MAX).unwrap() else {
        panic!()
    };
    assert_eq!(closure.members, BTreeSet::from([cmd(0)]));
    // A new command on the hot key no longer depends on the retired,
    // executed predecessor (its effects are complete); it depends on c1.
    let i2 = t.initialize(cmd(2), payload(2), k("hot")).unwrap();
    assert_eq!(i2.deps, vec![cmd(1)]);
    t.accept(cmd(2), vec![cmd(1)]).unwrap();
    t.execute(cmd(1)).unwrap();
    // Retiring c1 does not drop c0's tombstone. What a tombstone
    // answers for is a dependency, and a dependency is named by
    // whoever holds the evidence -- which need not be a record in this
    // table. The memory is bounded by recency instead: the table has
    // room for two records, so it remembers its last two retirements.
    t.retire(&cmd(1)).unwrap();
    assert!(t.tombstones().contains(&cmd(1)));
    assert!(t.tombstones().contains(&cmd(0)));
    assert_eq!(t.phase_of(&cmd(0)), Some(Phase::Executed));
    t.commit(cmd(2)).unwrap();
    t.execute(cmd(2)).unwrap();
    t.retire(&cmd(2)).unwrap();
    // The third retirement pushes the oldest out, and only the oldest.
    assert_eq!(
        t.tombstones().len(),
        2,
        "the table remembers as many retirements as it has room for records"
    );
    assert!(!t.tombstones().contains(&cmd(0)));
    assert!(t.tombstones().contains(&cmd(1)));
    assert!(t.tombstones().contains(&cmd(2)));
    // The key's next command still depends on the latest one, retired
    // as it is (task-d06): a replica that has not executed c2 yet must not
    // execute c3 first, and one that has reads c2's tombstone as EXECUTED.
    let i3 = t.initialize(cmd(3), payload(3), k("hot")).unwrap();
    assert_eq!(i3.deps, vec![cmd(2)]);
    t.accept(cmd(3), i3.deps)
        .expect("the tombstone answers for c2");
}

/// Run `command` through to EXECUTED under its own dependencies.
fn run_through(
    t: &mut CommandTable,
    command: CommandId,
    i: u8,
    keys: Vec<Vec<u8>>,
) -> Vec<CommandId> {
    let deps = t.initialize(command, payload(i), keys).unwrap().deps;
    t.accept(command, deps.clone()).unwrap();
    t.commit(command).unwrap();
    t.execute(command).unwrap();
    deps
}

/// What a report still names is the last `capacity` retirements, however
/// many keys there are (task-d05).
///
/// The tombstones keep every key's latest command for the guards, and
/// with commands on ever new keys every one of them is some key's latest:
/// a report bounded by the tombstones grew with the keys. The domain uses
/// one conservative key today, so this is the table's contract rather
/// than a case `coordd` meets.
#[test]
fn history_on_distinct_keys_is_forgotten_past_the_window() {
    let capacity = 4usize;
    let mut t = CommandTable::with_capacity(capacity);
    for i in 1..=40u8 {
        let key = alloc_key(i);
        run_through(&mut t, cmd(i), i, vec![key]);
        t.retire(&cmd(i)).unwrap();
    }
    // Each command is its key's latest, so each keeps its tombstone.
    assert_eq!(t.tombstones().len(), 40);
    let remembered: Vec<u8> = (1..=40u8).filter(|i| !t.forgotten(&cmd(*i))).collect();
    assert_eq!(remembered, vec![37, 38, 39, 40]);
    for i in 1..=40u8 {
        assert_eq!(t.phase_of(&cmd(i)), Some(Phase::Executed), "command {i}");
    }
}

/// A reclaim retires what executed in the order it executed (task-d33,
/// protocol_sim row 3, three voters, seed 22).
///
/// A table past its capacity -- commands let in beyond it, a recovery's
/// reserve -- reclaims more executed records at once than the window a
/// report names. Retired in identity order, a command executed a moment
/// before could go into the window first and out of it within the same
/// reclaim: the deposed leader's report left it out, the candidate still
/// held it pre-accepted and re-proposed it, and the voters executed two
/// decisions of it. The window has to be the last `capacity` commands
/// executed, which is what a replica's refusal of a candidate behind it
/// counts.
#[test]
fn a_reclaim_retires_in_the_order_commands_executed() {
    let capacity = 4usize;
    let mut t = CommandTable::with_capacity(capacity);
    for i in 1..=12u8 {
        let deps = t
            .initialize_beyond_capacity(cmd(i), payload(i), vec![alloc_key(i)])
            .unwrap()
            .deps;
        t.accept(cmd(i), deps).unwrap();
        t.commit(cmd(i)).unwrap();
        t.execute(cmd(i)).unwrap();
    }
    assert_eq!(t.reclaim(), 12);
    let remembered: Vec<u8> = (1..=12u8).filter(|i| !t.forgotten(&cmd(*i))).collect();
    assert_eq!(remembered, vec![9, 10, 11, 12]);
}

/// A command whose turn has come takes the recovery reserve and stops one
/// past the capacity (task-d71, protocol_sim row 3, five voters, seed 158).
/// New admission stops an eighth short of it; recovery work alone passes
/// it, bounded by the largest Sync and catch-up page.
#[test]
fn the_reserve_takes_a_command_whose_turn_has_come_one_past_the_capacity() {
    let capacity = 16usize;
    let reserve = capacity / coord_consensus::RECOVERY_RESERVE_PARTS;
    let mut t = CommandTable::with_capacity(capacity);
    let mut n = 0u8;
    let mut next = || {
        n += 1;
        n
    };
    for _ in 0..capacity - reserve {
        let i = next();
        t.initialize(cmd(i), payload(i), vec![alloc_key(i)])
            .unwrap();
    }
    let i = next();
    assert_eq!(
        t.initialize(cmd(i), payload(i), vec![alloc_key(i)]).err(),
        Some(InitError::Backpressure)
    );
    for _ in 0..=reserve {
        let i = next();
        t.initialize_in_reserve(cmd(i), payload(i), vec![alloc_key(i)])
            .unwrap();
    }
    assert_eq!(t.len(), capacity + 1);
    let i = next();
    assert_eq!(
        t.initialize_in_reserve(cmd(i), payload(i), vec![alloc_key(i)])
            .err(),
        Some(InitError::Backpressure)
    );
    t.initialize_beyond_capacity(cmd(i), payload(i), vec![alloc_key(i)])
        .unwrap();
    assert_eq!(t.len(), capacity + 2);
}

fn alloc_key(i: u8) -> Vec<u8> {
    vec![b'k', i]
}

/// A released command that was set aside leaves the counts (task-d24 with
/// task-d67): released, it stands for no history at all.
#[test]
fn a_released_set_aside_command_leaves_the_counts() {
    let (x, y) = (cmd(1), cmd(2));
    let mut leader = CommandTable::new();
    let ly = leader.initialize(y, payload(2), k("key")).unwrap();
    let mut follower = CommandTable::new();
    follower.initialize(x, payload(1), k("key")).unwrap();
    follower.initialize(y, payload(2), k("key")).unwrap();
    follower.record_leader_path(y, 0, in_ballot(0), &ly.paths);
    assert_eq!(
        follower.log(b"key").unwrap().set_aside_commands(),
        &BTreeSet::from([x])
    );
    assert_eq!(follower.path_head(b"key"), leader.path_head(b"key"));
    assert!(follower.release(&x));
    assert!(
        follower
            .log(b"key")
            .unwrap()
            .set_aside_commands()
            .is_empty()
    );
    assert_eq!(follower.unordered(), (0, BTreeSet::new()));
}
