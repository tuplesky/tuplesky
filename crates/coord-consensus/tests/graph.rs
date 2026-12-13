//! task-21 acceptance: direct-set equality differs from full path
//! evidence; leader synchronization aligns follower paths; duplicate and
//! reordered messages converge; closure traversal is exact and
//! incremental; backpressure refuses new work without deleting unresolved
//! acceptance; dependency rows round-trip.

use std::collections::BTreeSet;

use coord_consensus::{
    ClosureProgress, CommandRecord, CommandTable, GuardViolation, InitError, Phase, RetireError,
    anchored_path, chain, decode_dependency, dependency_key, dependency_update, empty_path,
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

#[test]
fn leader_synchronization_aligns_follower_paths() {
    // Leader order: a (seq 0), b (seq 1). The follower saw b before a.
    let (a, b, c) = (cmd(1), cmd(2), cmd(3));
    let mut leader = CommandTable::new();
    let la = leader.initialize(a, payload(1), k("key")).unwrap();
    let lb = leader.initialize(b, payload(2), k("key")).unwrap();
    let mut follower = CommandTable::new();
    follower.initialize(b, payload(2), k("key")).unwrap();
    follower.initialize(a, payload(1), k("key")).unwrap();
    assert_ne!(follower.path_head(b"key"), leader.path_head(b"key"));
    // The leader's fast acknowledgements (seqnum + path) synchronize the
    // follower's log: its head now equals the leader's.
    follower.record_leader_path(a, 0, in_ballot(0), &la.paths);
    follower.record_leader_path(b, 1, in_ballot(0), &lb.paths);
    assert_eq!(follower.path_head(b"key"), leader.path_head(b"key"));
    // A next command carries equal evidence on both.
    let lc = leader.initialize(c, payload(3), k("key")).unwrap();
    let fc = follower.initialize(c, payload(3), k("key")).unwrap();
    assert_eq!(lc.path, fc.path);
    // Leader evidence arriving before the follower appended the command
    // is applied at the append (no lost synchronization).
    let d = cmd(4);
    let ld = leader.initialize(d, payload(4), k("key")).unwrap();
    let mut late = CommandTable::new();
    late.record_leader_path(d, 3, in_ballot(0), &ld.paths);
    let fd = late.initialize(d, payload(4), k("key")).unwrap();
    assert_eq!(fd.paths, ld.paths);
}

/// A command pre-accepted ahead of one the leader then ordered first is
/// set aside (task-d34's F7, under task-d67's rule).
///
/// The follower saw x, then y; the leader ordered y, then x. Its record of
/// x does not depend on y, so a log reading y then x would claim a history
/// the follower's records do not hold, and a fast acknowledgement of a
/// next command z over it could not be rebuilt from them. Synchronized to
/// y, the follower sets x aside: its head digests y alone, which every
/// record on the chain holds in the leader's order. That head is not the
/// leader's, which is through x, so z is slow, never wrong.
#[test]
fn a_command_left_behind_a_synchronization_is_set_aside() {
    let (x, y, z) = (cmd(1), cmd(2), cmd(3));
    let mut leader = CommandTable::new();
    let ly = leader.initialize(y, payload(2), k("key")).unwrap();
    let lx = leader.initialize(x, payload(1), k("key")).unwrap();
    assert_eq!(lx.deps, vec![y]);
    let mut follower = CommandTable::new();
    let fx = follower.initialize(x, payload(1), k("key")).unwrap();
    assert!(!fx.deps.contains(&y));
    follower.initialize(y, payload(2), k("key")).unwrap();

    follower.record_leader_path(y, 0, in_ballot(0), &ly.paths);
    let log = follower.log(b"key").unwrap();
    assert_eq!(log.pending(), &[] as &[CommandId]);
    assert_eq!(log.set_aside_commands(), &BTreeSet::from([x]));
    assert_eq!(follower.path_head(b"key"), ly.paths[0].1);
    assert_ne!(follower.path_head(b"key"), leader.path_head(b"key"));
    let lz = leader.initialize(z, payload(3), k("key")).unwrap();
    let mut early = follower.clone();
    let fz = early.initialize(z, payload(3), k("key")).unwrap();
    assert_ne!(fz.path, lz.path, "no fast evidence over x's stale record");

    // The leader's order for x, a set-aside command, is applied as any
    // other: the head is the leader's again.
    follower.record_leader_path(x, 1, in_ballot(0), &lx.paths);
    assert!(
        follower
            .log(b"key")
            .unwrap()
            .set_aside_commands()
            .is_empty()
    );
    assert_eq!(follower.path_head(b"key"), lx.paths[0].1);
    let fz = follower.initialize(z, payload(3), k("key")).unwrap();
    assert_eq!(fz.path, lz.path);

    // A synchronization that arrived before its command was appended here
    // sets aside what was appended before the command, whenever that was.
    let mut late = CommandTable::new();
    late.record_leader_path(y, 0, in_ballot(0), &ly.paths);
    late.initialize(x, payload(1), k("key")).unwrap();
    late.initialize(y, payload(2), k("key")).unwrap();
    assert_eq!(
        late.log(b"key").unwrap().set_aside_commands(),
        &BTreeSet::from([x])
    );
    assert_eq!(late.path_head(b"key"), ly.paths[0].1);
    assert_ne!(late.path_head(b"key"), leader.path_head(b"key"));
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

/// A command catch-up installs decided is not appended (task-d67): its
/// place is in a leader's prefix, and a synchronization held for it is
/// applied at the install.
#[test]
fn a_command_installed_decided_is_not_appended() {
    let (x, y) = (cmd(1), cmd(2));
    let mut leader = CommandTable::new();
    let lx = leader.initialize(x, payload(1), k("key")).unwrap();
    let ly = leader.initialize(y, payload(2), k("key")).unwrap();
    let mut t = CommandTable::new();
    t.initialize_installed(x, payload(1), k("key")).unwrap();
    assert_eq!(t.log(b"key").unwrap().pending(), &[] as &[CommandId]);
    t.record_leader_path(y, 1, in_ballot(0), &ly.paths);
    t.initialize_installed(y, payload(2), k("key")).unwrap();
    assert_eq!(t.path_head(b"key"), leader.path_head(b"key"));
    assert_eq!(t.conflicts(&k("key")), vec![y], "the key's latest moves");
    let _ = lx;
}

/// A log's position is the ballot whose leader numbered it and that
/// number (task-d68): a new leader's first proposal is above everything
/// an earlier ballot synchronized, and a Sync's entry never moves it.
#[test]
fn positions_are_ballot_scoped() {
    let (a, c, d, e) = (cmd(1), cmd(3), cmd(4), cmd(5));
    let mut old = CommandTable::new();
    let la = old.initialize(a, payload(1), k("key")).unwrap();
    let mut follower = CommandTable::new();
    follower.initialize(a, payload(1), k("key")).unwrap();
    follower.record_leader_path(a, 19, in_ballot(0), &la.paths);
    assert_eq!(follower.path_head(b"key"), la.paths[0].1);

    // The new leader anchors and numbers from zero.
    let mut new = CommandTable::new();
    new.anchor_all(b"key", &[a]);
    let lc = new.initialize(c, payload(3), k("key")).unwrap();
    new.synchronize_own(c, ballot(1).unwrap(), 0);
    let fc = follower.initialize(c, payload(3), k("key")).unwrap();
    assert_ne!(fc.path, lc.path, "pre-accepted before the first adoption");
    follower.record_leader_path(c, 0, in_ballot(1), &lc.paths);
    assert_eq!(follower.path_head(b"key"), new.path_head(b"key"));
    let ld = new.initialize(d, payload(4), k("key")).unwrap();
    new.synchronize_own(d, ballot(1).unwrap(), 1);
    let fd = follower.initialize(d, payload(4), k("key")).unwrap();
    assert_eq!(fd.path, ld.path, "fast from the first fresh adoption");

    // A Sync's entry, numbered in the ballot it was ordered in, takes its
    // command out and sets aside the rest of the suffix, which chained
    // through it; the position does not move.
    let mut synced = CommandTable::new();
    synced.initialize(e, payload(5), k("key")).unwrap();
    synced.initialize(d, payload(4), k("key")).unwrap();
    synced.record_leader_path(e, 40, None, &[(b"key".to_vec(), Digest32([7; 32]))]);
    let log = synced.log(b"key").unwrap();
    assert_eq!(log.position(), None);
    assert_eq!(log.set_aside_commands(), &BTreeSet::from([d]));
    assert_eq!(synced.path_head(b"key"), empty_path());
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

/// A new leader's first fresh proposal follows the recovered tails, and
/// so does its path (task-d34, F7).
///
/// The leader's own appends never passed through t, which it installed
/// from a Sync and anchors after. A follower whose appends were the same,
/// and which has not installed t, derives x from b alone. Hashed through
/// the leader's appends, x's path was the same on both while its
/// dependencies were not, and the fast acknowledgement of the command
/// after x, with equal dependencies and an equal path, was a fast decision
/// over two histories (protocol_sim row 10, three voters, seed 52).
#[test]
fn a_leaders_path_follows_the_tails_it_anchors_after() {
    let (b, t, x, y) = (cmd(1), cmd(2), cmd(3), cmd(4));
    let mut leader = CommandTable::new();
    let mut follower = CommandTable::new();
    let lb = leader.initialize(b, payload(1), k("key")).unwrap();
    follower.initialize(b, payload(1), k("key")).unwrap();
    follower.record_leader_path(b, 0, in_ballot(0), &lb.paths);
    assert_eq!(leader.path_head(b"key"), follower.path_head(b"key"));

    leader.anchor_all(b"key", &[t, b]);
    assert_eq!(leader.path_head(b"key"), anchored_path(&[b, t]));
    let lx = leader.initialize(x, payload(3), k("key")).unwrap();
    let fx = follower.initialize(x, payload(3), k("key")).unwrap();
    assert_eq!(lx.deps, vec![t, b]);
    assert_eq!(fx.deps, vec![b]);
    assert_ne!(lx.path, fx.path);
    let ly = leader.initialize(y, payload(4), k("key")).unwrap();
    let mut behind = follower.clone();
    let fy = behind.initialize(y, payload(4), k("key")).unwrap();
    assert_eq!(ly.deps, fy.deps);
    assert_ne!(ly.path, fy.path, "equal dependencies over another history");

    // Synchronized to the leader's order for x, the follower's paths are
    // the leader's again.
    follower.record_leader_path(x, 1, in_ballot(0), &lx.paths);
    let fy = follower.initialize(y, payload(4), k("key")).unwrap();
    assert_eq!(fy.path, ly.path);
}

#[test]
fn duplicate_and_reordered_messages_converge() {
    let (a, b) = (cmd(1), cmd(2));
    let mut t = CommandTable::new();
    // Leader evidence for b first (placeholder), then a, then b's payload,
    // then b's payload again, then a's again.
    t.expect(b).unwrap();
    t.expect(b).unwrap();
    assert_eq!(t.conflicts(&k("key")), vec![], "placeholder invisible");
    t.initialize(a, payload(1), k("key")).unwrap();
    let first = t.initialize(b, payload(2), k("key")).unwrap();
    assert_eq!(first.deps, vec![a]);
    assert_eq!(
        t.initialize(b, payload(2), k("key")),
        Err(InitError::AlreadyInitialized)
    );
    assert_eq!(
        t.initialize(a, payload(1), k("key")),
        Err(InitError::AlreadyInitialized)
    );
    assert_eq!(t.record(&b).unwrap().deps, vec![a]);
    assert_eq!(t.record(&b).unwrap().path, first.path);
    assert_eq!(t.len(), 2);
    // An identical table built in the converged order agrees.
    let mut u = CommandTable::new();
    u.initialize(a, payload(1), k("key")).unwrap();
    u.initialize(b, payload(2), k("key")).unwrap();
    assert_eq!(u.record(&b), t.record(&b));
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

/// A command retired before the evidence that names it arrives is still
/// executed as far as that evidence is concerned.
///
/// This is the shape a follower is in under concurrent callers. Its
/// table holds the leader's proposals as well as its own records, so it
/// fills -- and reclaims -- ahead of the leader, and the proposal that
/// arrives next names the command it just retired. Nothing in the table
/// referred to that command when it went, because the dependency the
/// proposal names lives in the proposal.
///
/// Before the tombstone was made unconditional, the guard read "unknown"
/// here for a command this replica had executed itself. The proposal
/// could then never be adopted, every later command queued behind it,
/// and the table stayed full: a replica that had answered two hundred
/// operations stopped answering any, permanently.
#[test]
fn a_dependency_retired_before_its_proposal_arrives_is_still_executed() {
    let mut t = CommandTable::with_capacity(2);
    t.initialize(cmd(0), payload(0), k("key")).unwrap();
    t.accept(cmd(0), vec![]).unwrap();
    t.commit(cmd(0)).unwrap();
    t.execute(cmd(0)).unwrap();
    t.retire(&cmd(0)).unwrap();
    assert!(
        !t.records().any(|(_, r)| r.deps.contains(&cmd(0))),
        "nothing in the table depends on the retired command"
    );

    // Now the leader's order for a later command arrives, naming it.
    t.initialize(cmd(1), payload(1), k("key")).unwrap();
    assert_eq!(
        t.adopt(cmd(1), vec![cmd(0)], None, Digest32([0; 32])),
        Ok(()),
        "the leader's order names a command this replica executed"
    );
}

#[test]
fn applied_synchronizations_are_not_taken_for_early_evidence() {
    let (a, b) = (cmd(1), cmd(2));
    let mut t = CommandTable::new();
    let ia = t.initialize(a, payload(1), k("key")).unwrap();
    t.record_leader_path(a, 1, in_ballot(0), &ia.paths);
    let before = t.log(b"key").unwrap().clone();
    assert_eq!(before.pending(), &[]);
    assert!(before.applied().contains(&a));
    // The same synchronization again, and an older reordered copy: no
    // change, and no early entry is recorded.
    t.record_leader_path(a, 1, in_ballot(0), &ia.paths);
    t.record_leader_path(a, 0, in_ballot(0), &[(b"key".to_vec(), Digest32([7; 32]))]);
    assert_eq!(t.log(b"key").unwrap(), &before);
    // A genuinely early synchronization is still remembered and applied
    // on append, and forgotten with the command.
    t.record_leader_path(b, 2, in_ballot(0), &[(b"key".to_vec(), Digest32([9; 32]))]);
    let ib = t.initialize(b, payload(2), k("key")).unwrap();
    assert_eq!(ib.paths[0].1, Digest32([9; 32]));
    assert_eq!(t.log(b"key").unwrap().pending(), &[]);
    t.accept(a, vec![]).unwrap();
    t.commit(a).unwrap();
    t.execute(a).unwrap();
    t.retire(&a).unwrap();
    assert!(!t.log(b"key").unwrap().applied().contains(&a));
    assert!(t.log(b"key").unwrap().applied().contains(&b));
}

/// A full table makes room from what it has finished, and only from
/// that.
///
/// The rule the module states -- only executed records may be retired --
/// says what may be forgotten. It does not say to forget nothing: a
/// table that waited for someone to call `retire` would turn its
/// capacity into a bound on how many commands a replica may execute for
/// as long as it runs, and the caller of the next one would wait out its
/// deadline against an idle cluster.
#[test]
fn a_full_table_reclaims_what_it_executed_and_nothing_else() {
    let mut t = CommandTable::with_capacity(2);
    t.initialize(cmd(0), payload(0), k("key")).unwrap();
    t.initialize(cmd(1), payload(1), k("key")).unwrap();

    // Nothing has finished, so nothing is reclaimable and the refusal
    // stands: a record in PRE-ACCEPT is work this replica still owes.
    assert_eq!(
        t.initialize(cmd(2), payload(2), k("key")),
        Err(InitError::Backpressure)
    );
    assert_eq!(t.len(), 2);
    assert_eq!(t.reclaim(), 0);

    // The first one executes. The next initialization needs no explicit
    // retirement: the table makes room from it, and the new command
    // still depends on the one that has not executed.
    t.accept(cmd(0), t.record(&cmd(0)).unwrap().deps.clone())
        .unwrap();
    t.commit(cmd(0)).unwrap();
    t.execute(cmd(0)).unwrap();
    let third = t.initialize(cmd(2), payload(2), k("key")).unwrap();
    assert_eq!(t.len(), 2, "the executed record made room for this one");
    assert_eq!(third.deps, vec![cmd(1)]);

    // And the retired command is still executed as far as anything that
    // depends on it is concerned.
    t.accept(cmd(1), t.record(&cmd(1)).unwrap().deps.clone())
        .unwrap();
    assert_eq!(t.phase_of(&cmd(0)), Some(Phase::Executed));
    assert!(t.tombstones().contains(&cmd(0)));

    // A table that never fills reclaims nothing: retirement is what a
    // full table does, not a policy of forgetting as soon as possible.
    let mut roomy = CommandTable::with_capacity(8);
    roomy.initialize(cmd(0), payload(0), k("key")).unwrap();
    roomy
        .accept(cmd(0), roomy.record(&cmd(0)).unwrap().deps.clone())
        .unwrap();
    roomy.commit(cmd(0)).unwrap();
    roomy.execute(cmd(0)).unwrap();
    roomy.initialize(cmd(1), payload(1), k("key")).unwrap();
    assert_eq!(roomy.phase_of(&cmd(0)), Some(Phase::Executed));
    assert_eq!(roomy.len(), 2);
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

/// The command after a reclaim still depends on the key's latest command,
/// retired or not (task-d06).
///
/// The table reclaims exactly when it is full, and before it computes the
/// next command's dependencies. Retirement used to clear the key's latest,
/// so the first command a full leader proposed named no dependency at all;
/// a follower still behind the command it should have named found it
/// ready and executed it first. On the leader nothing looked wrong: what
/// it retired had executed there.
#[test]
fn the_command_after_a_reclaim_still_depends_on_the_last_one() {
    let capacity = 4u8;
    let mut t = CommandTable::with_capacity(usize::from(capacity));
    let mut previous = None;
    for i in 1..=capacity {
        let deps = run_through(&mut t, cmd(i), i, k("conservative"));
        assert_eq!(deps, previous.into_iter().collect::<Vec<_>>());
        previous = Some(cmd(i));
    }
    // Full, so this reclaims every executed record first.
    let next = t
        .initialize(cmd(100), payload(100), k("conservative"))
        .unwrap();
    assert_eq!(
        next.deps,
        vec![cmd(capacity)],
        "the chain broke at the reclaim"
    );
    assert!(t.record(&cmd(capacity)).is_none(), "it was retired");
    assert_eq!(t.phase_of(&cmd(capacity)), Some(Phase::Executed));
    assert_eq!(t.conflicts(&k("conservative")), vec![cmd(100)]);
}

/// A key's latest command keeps its tombstone however many retirements
/// follow on other keys, because the next command on that key will name
/// it and the guards must answer for it (task-d06). Every other tombstone
/// still goes by age.
#[test]
fn a_keys_latest_tombstone_outlives_the_bound() {
    let capacity = 2u8;
    let mut t = CommandTable::with_capacity(usize::from(capacity));
    run_through(&mut t, cmd(1), 1, k("quiet"));
    t.retire(&cmd(1)).unwrap();
    for i in 2..=8u8 {
        run_through(&mut t, cmd(i), i, k("busy"));
        t.retire(&cmd(i)).unwrap();
    }
    assert!(
        t.tombstones().contains(&cmd(1)),
        "the quiet key's latest lost its tombstone"
    );
    assert!(!t.tombstones().contains(&cmd(2)), "an old tombstone stayed");
    let next = t.initialize(cmd(50), payload(50), k("quiet")).unwrap();
    assert_eq!(next.deps, vec![cmd(1)]);
    t.accept(cmd(50), next.deps)
        .expect("the guard answers for it");
    // Superseded, it goes in its turn.
    t.commit(cmd(50)).unwrap();
    t.execute(cmd(50)).unwrap();
    t.retire(&cmd(50)).unwrap();
    for i in 9..=12u8 {
        run_through(&mut t, cmd(i), i, k("busy"));
        t.retire(&cmd(i)).unwrap();
    }
    assert!(
        !t.tombstones().contains(&cmd(1)),
        "a superseded tombstone stayed"
    );
    assert!(
        t.tombstones().contains(&cmd(50)),
        "the quiet key's new latest"
    );
}

/// A command this replica executed is answered for as executed however
/// long ago it was retired, and the tombstones stay bounded (task-d05).
///
/// The tombstones are a recency window: what this replica still keeps
/// about a command. Recovery asks a different question of commands far
/// older than that window -- did this replica execute it at all -- and a
/// replica that answered "unknown" for its own history treated it as work
/// to do: a placeholder, a payload to fetch, a table filling with it.
#[test]
fn an_executed_command_is_answered_for_long_after_its_tombstone_went() {
    let capacity = 2u8;
    let mut t = CommandTable::with_capacity(usize::from(capacity));
    for i in 1..=40u8 {
        run_through(&mut t, cmd(i), i, k("conservative"));
        t.retire(&cmd(i)).unwrap();
    }
    assert!(
        t.tombstones().len() <= usize::from(capacity) + 1,
        "the tombstones grew with the history: {}",
        t.tombstones().len()
    );
    assert!(!t.tombstones().contains(&cmd(1)));
    for i in 1..=40u8 {
        assert_eq!(t.phase_of(&cmd(i)), Some(Phase::Executed), "command {i}");
    }
    // A command never seen is still unknown.
    assert_eq!(t.phase_of(&cmd(99)), None);
    // Restored from an executed identity whose rows are gone, a command is
    // remembered as executed too.
    let mut restored = CommandTable::with_capacity(usize::from(capacity));
    restored.restore_executed(&cmd(7));
    assert_eq!(restored.phase_of(&cmd(7)), Some(Phase::Executed));
    assert!(restored.record(&cmd(7)).is_none());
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

/// A command is forgotten only once the table has executed its capacity
/// past it, whatever order it was retired in (#169 review). Retired ahead
/// of the commands it executed after, the last command executed left the
/// window a report names with nothing executed past it: a voter that
/// forgot it still promised a candidate that never executed it.
#[test]
fn a_command_retired_early_is_forgotten_only_a_table_of_executions_later() {
    let capacity = 4usize;
    let mut t = CommandTable::with_capacity(capacity);
    for i in 1..=8u8 {
        let deps = t
            .initialize_beyond_capacity(cmd(i), payload(i), vec![alloc_key(i)])
            .unwrap()
            .deps;
        t.accept(cmd(i), deps).unwrap();
        t.commit(cmd(i)).unwrap();
        t.execute(cmd(i)).unwrap();
    }
    t.retire(&cmd(8)).unwrap();
    for i in 1..=7u8 {
        t.retire(&cmd(i)).unwrap();
    }
    let remembered: Vec<u8> = (1..=8u8).filter(|i| !t.forgotten(&cmd(*i))).collect();
    assert_eq!(remembered, vec![4, 5, 6, 7, 8]);
}

/// A command is forgotten only once its execution is durable here, and
/// the executions counted past it are durable ones (task-d90, design
/// Section 4.5, "Releasing before the execution group is durable",
/// point 2).
///
/// A forgotten command is refused and left out of this replica's reports
/// on the ground that its effects are in its durable state. Counted over
/// executions in memory, a voter forgot a command whose execution group
/// was not journaled yet; released before that group was durable, and
/// every voter crashing, it would be in no report.
#[test]
fn a_command_is_forgotten_only_once_its_execution_is_durable() {
    let capacity = 4usize;
    let mut t = CommandTable::with_capacity(capacity);
    t.track_execution_durability();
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
    let remembered =
        |t: &CommandTable| -> Vec<u8> { (1..=12u8).filter(|i| !t.forgotten(&cmd(*i))).collect() };
    // Executed and retired, and none of it in the journal: nothing goes.
    assert_eq!(remembered(&t), (1..=12u8).collect::<Vec<_>>());
    // Durable through the sixth: what has four durable executions past it.
    t.executions_durable_except(6);
    assert_eq!(remembered(&t), (3..=12u8).collect::<Vec<_>>());
    // A smaller count of durable executions moves nothing back.
    t.executions_durable_except(9);
    assert_eq!(remembered(&t), (3..=12u8).collect::<Vec<_>>());
    // All durable: the window alone, as a table that does not track.
    t.executions_durable_except(0);
    assert_eq!(remembered(&t), vec![9, 10, 11, 12]);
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

/// The closure of a record stops at any command this replica executed and
/// retired, however long ago, not only at one still in the tombstone
/// window (task-d05).
///
/// A restart retires every executed record at once, and the tombstones
/// then keep only the last `capacity` of them. A record still live after
/// the restart -- committed, not yet executed -- whose dependencies reach
/// further back met a command the guards answer EXECUTED for and the
/// closure called unknown. Executing it failed as `DependencyUnknown` on
/// every restart: the `--fault leader` stop on #98.
#[test]
fn a_closure_stops_at_history_older_than_the_tombstones() {
    let record = |phase: Phase, deps: &[u8]| coord_consensus::CommandRecord {
        phase,
        deps: deps.iter().copied().map(cmd).collect(),
        keys: k("conservative"),
        payload: Some(payload(0)),
        paths: Vec::new(),
        synced_seq: None,
        path: empty_path(),
    };
    // Six commands executed in a chain, and a seventh, committed and not
    // executed, that depends on the first.
    let mut rows: Vec<_> = (1..=6u8)
        .map(|i| {
            let deps: Vec<u8> = if i == 1 { Vec::new() } else { vec![i - 1] };
            (cmd(i), record(Phase::Accept, &deps))
        })
        .collect();
    rows.push((cmd(7), record(Phase::Commit, &[1])));
    let mut t = CommandTable::restore(Some(2), rows);
    for i in 1..=6u8 {
        t.restore_executed(&cmd(i));
    }
    for i in 1..=6u8 {
        t.retire(&cmd(i)).unwrap();
    }
    assert!(
        !t.tombstones().contains(&cmd(1)),
        "command 1 left the window"
    );
    assert_eq!(t.phase_of(&cmd(1)), Some(Phase::Executed));
    let cursor = t.closure_start(cmd(7)).unwrap();
    let ClosureProgress::Complete(closure) = t
        .closure_step(cursor, usize::MAX)
        .expect("the closure stops at an executed command")
    else {
        panic!("an unbounded step completes");
    };
    assert_eq!(closure.members, BTreeSet::from([cmd(1)]));
}

/// A table restored with a commit missing between two committed commands
/// has two committed tails, and nothing in it says which one is last. The
/// next command anchored at them depends on both, so it follows the real
/// tail whichever it is (task-d12).
///
/// A live table cannot get there -- a commit waits for its dependencies'
/// -- but a restart can: a command installed from a Sync comes back at
/// COMMIT from its row, while one committed from votes left its row at
/// ACCEPT.
#[test]
fn a_command_anchored_at_every_committed_tail_follows_the_last_one() {
    // The earlier of the two committed commands takes the larger
    // identity, so a choice by identity picks the wrong one.
    let (one, two) = (cmd(1), cmd(2));
    let (early, late) = (one.max(two), one.min(two));
    let between = cmd(3);
    let mut live = CommandTable::new();
    for (i, c) in [early, between, late].into_iter().enumerate() {
        live.initialize(c, payload(i as u8), k("key")).unwrap();
    }
    live.accept(early, vec![]).unwrap();
    live.accept(between, vec![early]).unwrap();
    live.accept(late, vec![between]).unwrap();
    // As the rows say after the restart: `between` at ACCEPT.
    let rows: Vec<(CommandId, CommandRecord)> = [
        (early, Phase::Commit),
        (between, Phase::Accept),
        (late, Phase::Commit),
    ]
    .into_iter()
    .map(|(c, phase)| {
        let mut record = live.record(&c).unwrap().clone();
        record.phase = phase;
        (c, record)
    })
    .collect();
    let mut table = CommandTable::restore(Some(32), rows);
    let tails = table.committed_tails(b"key");
    assert_eq!(tails.len(), 2, "{tails:?}");
    assert!(tails.contains(&early) && tails.contains(&late));
    table.anchor_all(b"key", &tails);
    let next = table.initialize(cmd(4), payload(4), k("key")).unwrap();
    assert!(
        next.deps.contains(&late),
        "the next command does not follow the last committed command: {:?}",
        next.deps
    );
    // Once, not for ever: the command after it follows it alone.
    let after = table.initialize(cmd(5), payload(5), k("key")).unwrap();
    assert_eq!(after.deps, vec![cmd(4)]);
}

/// task-d24: releasing an undecided record repairs the conflict index: a
/// key whose latest command it was takes the released command's own
/// dependencies, so the next command on the key follows what the released
/// one followed; a decided record is never released.
#[test]
fn releasing_the_latest_command_hands_the_key_back_to_its_predecessor() {
    let id = |n: u8| CommandId(Digest32([n; 32]));
    let key = vec![b"*".to_vec()];
    let mut t = CommandTable::with_capacity(16);
    let a = t.initialize(id(1), Digest32([1; 32]), key.clone()).unwrap();
    assert!(a.deps.is_empty());
    let b = t.initialize(id(2), Digest32([2; 32]), key.clone()).unwrap();
    assert_eq!(b.deps, vec![id(1)]);
    assert!(t.release(&id(2)));
    assert_eq!(t.phase_of(&id(2)), None);
    let c = t.initialize(id(3), Digest32([3; 32]), key.clone()).unwrap();
    assert_eq!(
        c.deps,
        vec![id(1)],
        "the next command follows the released one's predecessor"
    );
    t.accept(id(1), vec![]).unwrap();
    t.commit(id(1)).unwrap();
    assert!(!t.release(&id(1)), "a decided record stays");
}

/// A released command leaves the key's path log (task-d24): the next
/// command's path is the one a replica that never held it computes, so
/// its fast-path evidence agrees with theirs.
#[test]
fn a_released_command_leaves_the_path_log() {
    let id = |n: u8| CommandId(Digest32([n; 32]));
    let key = vec![b"*".to_vec()];
    let mut released = CommandTable::with_capacity(16);
    released
        .initialize(id(1), Digest32([1; 32]), key.clone())
        .unwrap();
    released
        .initialize(id(2), Digest32([2; 32]), key.clone())
        .unwrap();
    assert!(released.release(&id(2)));
    let after_release = released
        .initialize(id(3), Digest32([3; 32]), key.clone())
        .unwrap();
    let mut never = CommandTable::with_capacity(16);
    never
        .initialize(id(1), Digest32([1; 32]), key.clone())
        .unwrap();
    let without = never
        .initialize(id(3), Digest32([3; 32]), key.clone())
        .unwrap();
    assert_eq!(after_release.paths, without.paths);
    assert_eq!(after_release.path, without.path);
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

fn cmd_n(n: u64) -> CommandId {
    let key = RetryKey {
        cluster_id: ClusterId([1; 16]),
        domain_id: DomainId([2; 16]),
        session_id: SessionId([3; 16]),
        client_instance_id: ClientInstanceId([4; 16]),
        request_sequence: RequestSequence::new(n + 1).unwrap(),
    };
    let request = LogicalRequest::new(
        NamespaceId([5; 16]),
        CanonicalOperation::Put(PutOp {
            key: b"one".to_vec(),
            value: vec![],
            lease: None,
            prev_kv: false,
        }),
    );
    CommandId::derive(&key, &request).unwrap()
}

/// A long-running table holds a few capacities of execution ordinals,
/// not one for every command it ever executed (task-d131), and answers
/// as the full map did: what it forgot executed before everything it
/// still orders, an execution is counted once, and the durable count
/// (task-d90) is of every execution.
#[test]
fn a_long_run_keeps_a_few_capacities_of_execution_ordinals() {
    let capacity = 16usize;
    let mut t = CommandTable::with_capacity(capacity);
    t.track_execution_durability();
    let total = 20_000u64;
    let mut most = 0;
    for n in 0..total {
        let c = cmd_n(n);
        let deps = t.initialize(c, Digest32([7; 32]), k("one")).unwrap().deps;
        t.accept(c, deps).unwrap();
        t.commit(c).unwrap();
        t.execute(c).unwrap();
        // The last few executions not durable yet, as a runtime with a
        // journal group in flight reports them.
        t.executions_durable_except(3);
        most = most.max(t.execution_ordinals().0);
    }
    let (held, noted) = t.execution_ordinals();
    assert_eq!(noted, total);
    assert!(most <= 4 * capacity, "held {most} ordinals at most");
    assert!(held >= capacity, "the window's ordinals are kept: {held}");

    let (old, older, recent) = (cmd_n(10), cmd_n(5), cmd_n(total - 1));
    assert!(t.forgotten(&old) && t.forgotten(&older));
    assert!(!t.forgotten(&recent));
    assert!(t.executed_before(&old, &recent));
    assert!(!t.executed_before(&recent, &old));
    assert!(t.executed_before(&cmd_n(total - 2), &recent));
    assert!(!t.executed_before(&recent, &recent));

    // A pruned command restored as executed again is not counted again.
    t.restore_executed(&old);
    assert_eq!(t.execution_ordinals().1, total);
    assert!(t.forgotten(&old));
}
