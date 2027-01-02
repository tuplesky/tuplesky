//! task-32 acceptance: packet loss, reorder, duplication and MTU
//! schedules reproduce from seeds with the same visible outcome as the
//! message-level baseline; the same seed gives the same datagram trace;
//! an MTU below the handshake fails within the bound; a stalled bulk lane
//! leaves control flowing through QUIC flow control alone; a sparse
//! observer and collector topology opens only what the roles need.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use coord_transport::{
    BoundIdentity, CloseReason, Congestion, Lane, Limits, Reordering, SendError, TransportError,
    WINDOW_FLOOR, evidence_frame,
};
use coord_transport_sim::{LinkFaults, NodeConfig, PacketWorld, SimEvent};
use coord_transport_testkit::{TestBinder, TestCa, TestIdentity};
use coord_types::ids::{ClusterId, DomainId, ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::PeerRole;

const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn inc() -> ReplicaIncarnation {
    ReplicaIncarnation::new(1).unwrap()
}

struct Fixture {
    ca: TestCa,
    ids: Vec<TestIdentity>,
}

fn fixture(roles: &[PeerRole]) -> Fixture {
    let ca = TestCa::new();
    let ids: Vec<TestIdentity> = roles
        .iter()
        .enumerate()
        .map(|(i, role)| ca.issue(&format!("node-{i}"), r(i as u8), inc(), *role))
        .collect();
    Fixture { ca, ids }
}

/// A world whose node identities are the fixture's own, registered with
/// the binder (the world presents exactly the certificates the binder
/// knows).
///
/// The fixture's identities, not freshly issued ones. The world is a
/// function of its seed *and* of the certificates it is handed, and a
/// certificate is not a fixed size: its serial number is random, and
/// about one issue in two hundred encodes it a byte shorter. Issuing
/// again for every world made two worlds on the same seed present
/// different handshakes one run in fifty or so, which read as the
/// simulator failing to reproduce when it was being given different
/// input.
fn registered_world(f: &Fixture, seed: u8, limits: Limits) -> (PacketWorld, Vec<BoundIdentity>) {
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    let mut expected = Vec::new();
    for id in &f.ids {
        binder.register(id);
        expected.push(id.expected());
    }
    let binder = Arc::new(binder);
    let configs = f
        .ids
        .iter()
        .map(|id| NodeConfig {
            identity: TestIdentity {
                name: id.name.clone(),
                replica: id.replica,
                incarnation: id.incarnation,
                role: id.role,
                chain: id.chain.clone(),
                key: id.key.clone_key(),
            },
            roots: f.ca.roots(),
            cluster: CLUSTER,
            domain: DOMAIN,
            binder: binder.clone(),
            limits,
            capabilities: vec![1],
        })
        .collect();
    (PacketWorld::new([seed; 32], configs), expected)
}

fn connected(events: &[SimEvent]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, SimEvent::Connected { .. }))
        .count()
}

/// Two voters exchange frames both ways over a control lane under the
/// given link faults; returns the world after every frame arrived.
fn exchange(f: &Fixture, seed: u8, faults: LinkFaults, frames: usize) -> PacketWorld {
    let (mut w, expected) = registered_world(f, seed, Limits::default());
    w.set_default_faults(faults);
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(
        w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1),
        "handshake and negotiation complete under faults"
    );
    for i in 0..frames {
        w.send(
            0,
            r(1),
            inc(),
            Lane::Control,
            DOMAIN,
            evidence_frame(&[0xa0, i as u8]).unwrap(),
        )
        .unwrap();
        w.send(
            1,
            r(0),
            inc(),
            Lane::Control,
            DOMAIN,
            evidence_frame(&[0xb0, i as u8]).unwrap(),
        )
        .unwrap();
    }
    let done = |w: &PacketWorld| {
        let o = w.visible_outcome();
        o.get(&(1, r(0), Lane::Control)).map_or(0, Vec::len) == frames
            && o.get(&(0, r(1), Lane::Control)).map_or(0, Vec::len) == frames
    };
    assert!(
        w.run_until(60_000, done),
        "every frame arrives under faults"
    );
    w
}

#[test]
fn loss_reorder_duplication_and_mtu_schedules_reproduce_and_keep_the_visible_outcome() {
    // One set of identities for every run below: a schedule reproduces
    // only when it is replayed against the same certificates.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let baseline = exchange(&f, 1, LinkFaults::default(), 8);
    let expected = baseline.visible_outcome();
    let faults = [
        LinkFaults {
            loss_ppm: 150_000,
            ..LinkFaults::default()
        },
        LinkFaults {
            reorder_ppm: 300_000,
            reorder_ticks: 40,
            delay_min: 2,
            delay_max: 30,
            ..LinkFaults::default()
        },
        LinkFaults {
            duplicate_ppm: 200_000,
            ..LinkFaults::default()
        },
        // Loss enough to drop some of a dozen datagrams (about a dozen at
        // the default acknowledgement cadence, task-d70): at 5% the check
        // below that the schedule lost any turned on one datagram, and
        // quinn-proto 0.11.18 sends one fewer here than 0.11.17 did.
        LinkFaults {
            mtu: 1300,
            loss_ppm: 150_000,
            ..LinkFaults::default()
        },
    ];
    for (k, fault) in faults.iter().enumerate() {
        let seed = 10 + k as u8;
        let first = exchange(&f, seed, *fault, 8);
        let (delivered, dropped) = first.datagrams();
        assert!(delivered > 0);
        if fault.loss_ppm > 0 {
            assert!(dropped > 0, "schedule {k} lost datagrams");
        }
        // Message-level visible outcome: every node saw every frame from
        // its peer on the control lane, regardless of packet faults. Order
        // within a lane may differ (independent streams), so compare sets.
        let mut got = first.visible_outcome();
        let mut want = expected.clone();
        for v in got.values_mut().chain(want.values_mut()) {
            v.sort();
        }
        assert_eq!(got, want, "schedule {k} changes the visible outcome");
        // The same seed reproduces the same datagram trace; another seed
        // under the same faults does not.
        let again = exchange(&f, seed, *fault, 8);
        assert_eq!(
            again.trace_digest(),
            first.trace_digest(),
            "schedule {k} is reproducible"
        );
        assert_eq!(again.datagrams(), first.datagrams());
        let other = exchange(&f, seed + 40, *fault, 8);
        assert_ne!(other.trace_digest(), first.trace_digest());
    }
}

#[test]
fn an_mtu_below_the_handshake_fails_within_the_bound() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let (mut w, expected) = registered_world(&f, 3, Limits::default());
    w.set_default_faults(LinkFaults {
        mtu: 600,
        ..LinkFaults::default()
    });
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    let reached = w.run_until(90_000, |w| w.connections(0) == 1);
    assert!(!reached, "initial packets never fit the path");
    assert_eq!(w.connections(0), 0);
    assert_eq!(w.connections(1), 0);
    let (_, dropped) = w.datagrams();
    assert!(dropped > 0);
}

#[test]
fn a_stalled_bulk_lane_leaves_control_flowing_through_flow_control_alone() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut limits = Limits::default();
    limits.lanes[Lane::Bulk.index()].max_uni_streams = 2;
    limits.lanes[Lane::Bulk.index()].stream_receive_window = 64 * 1024;
    limits.lanes[Lane::Bulk.index()].receive_window = 128 * 1024;
    // The queue admits the whole offered burst here: this test is about
    // what a stalled lane does to control latency, not about refusal.
    limits.lanes[Lane::Bulk.index()].queue_depth = 64;
    let (mut w, expected) = registered_world(&f, 5, limits);
    for lane in [Lane::Control, Lane::Bulk] {
        w.connect(
            0,
            1,
            PeerRole::Voter,
            Some(inc()),
            lane,
            "node-1",
            expected[1].clone(),
        )
        .unwrap();
    }
    assert!(w.run_until(20_000, |w| w.connections(0) == 2 && w.connections(1) == 2));
    let _ = w.take_events(1);
    // Node 1 stops reading its bulk lane; node 0 keeps pushing bulk.
    w.stall(1, Lane::Bulk);
    for i in 0..40u8 {
        w.send(
            0,
            r(1),
            inc(),
            Lane::Bulk,
            DOMAIN,
            evidence_frame(&vec![i; 30 * 1024]).unwrap(),
        )
        .unwrap();
    }
    w.run_until(5_000, |_| false);
    let before = w.visible_outcome();
    assert!(
        !before.contains_key(&(1, r(0), Lane::Bulk)),
        "nothing bulk is read while stalled"
    );
    // Control frames still arrive, promptly, on their own connection.
    let t0 = w.tick();
    w.send(
        0,
        r(1),
        inc(),
        Lane::Control,
        DOMAIN,
        evidence_frame(b"vote").unwrap(),
    )
    .unwrap();
    assert!(w.run_until(2_000, |w| {
        w.visible_outcome()
            .get(&(1, r(0), Lane::Control))
            .is_some_and(|v| v.len() == 1)
    }));
    assert!(
        w.tick() - t0 < 1_000,
        "control latency is unaffected by the stalled bulk lane"
    );
    // Resuming the bulk consumer drains the backlog; nothing was lost or
    // buffered beyond the windows.
    w.resume(1, Lane::Bulk);
    assert!(w.run_until(120_000, |w| {
        w.visible_outcome()
            .get(&(1, r(0), Lane::Bulk))
            .is_some_and(|v| v.len() == 40)
    }));
    let closed: Vec<SimEvent> = w.take_events(1);
    let _ = closed;
}

#[test]
fn a_sparse_observer_and_collector_topology_opens_only_what_roles_need() {
    let roles = [
        PeerRole::Voter,
        PeerRole::Voter,
        PeerRole::Voter,
        PeerRole::Observer,
        PeerRole::Frontend,
    ];
    let f = fixture(&roles);
    let (mut w, expected) = registered_world(&f, 7, Limits::default());
    // Voters: a ring of control lanes, not a full mesh of every lane.
    for (a, b) in [(0, 1), (1, 2), (2, 0)] {
        w.connect(
            a,
            b,
            PeerRole::Voter,
            Some(inc()),
            Lane::Control,
            &format!("node-{b}"),
            expected[b].clone(),
        )
        .unwrap();
    }
    // The observer follows one voter on the bulk lane only.
    w.connect(
        3,
        0,
        PeerRole::Observer,
        Some(inc()),
        Lane::Bulk,
        "node-0",
        expected[0].clone(),
    )
    .unwrap();
    // The frontend collector reaches every voter on a unary lane.
    for (v, exp) in expected.iter().enumerate().take(3) {
        w.connect(
            4,
            v,
            PeerRole::Frontend,
            None,
            Lane::Unary,
            &format!("node-{v}"),
            exp.clone(),
        )
        .unwrap();
    }
    assert!(w.run_until(30_000, |w| {
        (0..5).map(|n| w.connections(n)).sum::<usize>() == 2 * 7
    }));
    assert_eq!(w.connections(3), 1, "observer: one bulk link");
    assert_eq!(w.connections(4), 3, "frontend: one unary link per voter");
    assert_eq!(
        w.connections(0),
        4,
        "voter 0: two ring links, the observer, the frontend"
    );
    // Lane admission by role, on both sides.
    assert!(matches!(
        w.connect(
            3,
            1,
            PeerRole::Observer,
            Some(inc()),
            Lane::Unary,
            "node-1",
            expected[1].clone()
        ),
        Err(TransportError::LaneNotAdmitted(Lane::Unary))
    ));
    assert!(matches!(
        w.connect(
            4,
            1,
            PeerRole::Client,
            None,
            Lane::Control,
            "node-1",
            expected[1].clone()
        ),
        Err(TransportError::LaneNotAdmitted(Lane::Control))
    ));
    // A frontend certificate claiming a voter role is rejected by the
    // acceptor after the real handshake.
    w.connect(
        4,
        2,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-2",
        expected[2].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| { w.nodes_closed(2) > 0 }));
    let events = w.take_events(2);
    assert!(events.iter().any(|e| matches!(
        e,
        SimEvent::Closed { reason: CloseReason::Rejected(m), .. } if m.contains("RoleNotAuthorized")
    )));
    let per_node: BTreeMap<usize, usize> = (0..5).map(|n| (n, w.connections(n))).collect();
    assert_eq!(per_node[&2], 3, "the rejected connection never counted");
    let _ = connected(&events);
}

#[test]
fn the_simulator_refuses_exactly_what_the_real_adapter_refuses() {
    // An overload scenario is only worth running if the simulator admits
    // what production admits. Appending to an unbounded queue would let a
    // burst through here that the real adapter answers with QueueFull,
    // TooManyGroups or TooLarge, so the visible outcome would differ and
    // memory would grow past the configured bounds.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut limits = Limits::default();
    limits.lanes[Lane::Bulk.index()].queue_depth = 4;
    limits.lanes[Lane::Bulk.index()].max_groups = 2;
    let (mut w, expected) = registered_world(&f, 11, limits);
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Bulk,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
    // Node 1 never reads, so nothing leaves the queue.
    w.stall(1, Lane::Bulk);
    let frame = || evidence_frame(&vec![9u8; 4096]).unwrap();
    let mut refused = None;
    for _ in 0..64 {
        if let Err(e) = w.send(0, r(1), inc(), Lane::Bulk, DOMAIN, frame()) {
            refused = Some(e);
            break;
        }
    }
    assert!(
        matches!(refused, Some(SendError::QueueFull { lane: Lane::Bulk })),
        "the group's depth is enforced: {refused:?}"
    );
    // A third group is refused rather than admitted beside the two.
    for group in [DomainId([7; 16]), DomainId([8; 16])] {
        let mut seen = None;
        for _ in 0..64 {
            if let Err(e) = w.send(0, r(1), inc(), Lane::Bulk, group, frame()) {
                seen = Some(e);
                break;
            }
        }
        assert!(
            matches!(
                seen,
                Some(SendError::QueueFull { .. }) | Some(SendError::TooManyGroups { .. })
            ),
            "{group:?}: {seen:?}"
        );
    }
    // A frame larger than the destination budget could never be admitted.
    let huge = vec![0u8; Limits::default().budget.destination_bytes + 1];
    assert!(
        matches!(
            w.send(0, r(1), inc(), Lane::Bulk, DOMAIN, huge),
            Err(SendError::TooLarge { .. })
        ),
        "an unsendable frame is refused up front"
    );
}

#[test]
fn the_dialer_binds_the_server_certificate_before_it_accepts_the_ack() {
    // Every certificate here is issued by one trusted authority, so TLS
    // succeeding says nothing about which node answered. Without the
    // binding the real dialer performs, the simulator would negotiate
    // with one node, register it under another replica and misattribute
    // everything it later received.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Voter]);
    let (mut w, expected) = registered_world(&f, 13, Limits::default());
    // Reach node 1 but claim to expect node 2.
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[2].clone(),
    )
    .unwrap();
    w.run_until(20_000, |w| w.nodes_closed(0) > 0);
    assert_eq!(w.connections(0), 0, "the wrong node is not a peer");
    let rejected = w.take_events(0).into_iter().any(|e| {
        matches!(
            e,
            SimEvent::Closed {
                reason: CloseReason::Rejected(ref m),
                ..
            } if m.contains("identity")
        )
    });
    assert!(rejected, "the mismatch is a rejection, not a connection");
    // The matching expectation still negotiates.
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1));
}

#[test]
fn a_sibling_domains_certificate_is_refused_here_as_the_real_binder_refuses_it() {
    // A cluster's domains share its issuer, so a sibling domain's node
    // holds a certificate from the authority every node here trusts, and
    // TLS succeeding says nothing about which domain it is for. The
    // binder takes the domain from the credential, never from the Hello
    // (Codex's P1 on #267), and the simulator refuses it where the real
    // adapter does: at the acceptor, and at a dialer that reached it.
    let sibling = DomainId([3; 16]);
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Observer]);
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    binder.register(&f.ids[0]);
    binder.register(&f.ids[1]);
    binder.register_in(&f.ids[2], sibling);
    let expected: Vec<BoundIdentity> = f.ids.iter().map(TestIdentity::expected).collect();
    let binder = Arc::new(binder);
    let configs = f
        .ids
        .iter()
        .map(|id| NodeConfig {
            identity: TestIdentity {
                name: id.name.clone(),
                replica: id.replica,
                incarnation: id.incarnation,
                role: id.role,
                chain: id.chain.clone(),
                key: id.key.clone_key(),
            },
            roots: f.ca.roots(),
            cluster: CLUSTER,
            domain: DOMAIN,
            binder: binder.clone(),
            limits: Limits::default(),
            capabilities: vec![1],
        })
        .collect();
    let mut w = PacketWorld::new([17; 32], configs);
    let refused = |events: Vec<SimEvent>, what: &str| {
        events.into_iter().any(|e| {
            matches!(
                e,
                SimEvent::Closed {
                    reason: CloseReason::Rejected(ref m),
                    ..
                } if m.contains(what)
            )
        })
    };

    // The sibling's observer dials a voter here, naming this domain.
    w.connect(
        2,
        0,
        PeerRole::Observer,
        Some(inc()),
        Lane::Control,
        "node-0",
        expected[0].clone(),
    )
    .unwrap();
    w.run_until(20_000, |w| w.nodes_closed(0) > 0);
    assert_eq!(
        w.connections(0),
        0,
        "the sibling's observer is no peer here"
    );
    assert!(
        refused(w.take_events(0), "DomainMismatch"),
        "the acceptor refuses the sibling's certificate by its domain"
    );

    // A voter here dials the sibling's node: its certificate is refused
    // by the dialer's own binding.
    w.connect(
        0,
        2,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-2",
        expected[2].clone(),
    )
    .unwrap();
    w.run_until(20_000, |w| w.nodes_closed(0) > 0);
    assert_eq!(w.connections(0), 0, "the sibling's node is no peer here");
    assert!(
        refused(w.take_events(0), "identity"),
        "the dialer refuses the server's certificate by its domain"
    );

    // This domain's own voters still negotiate.
    w.connect(
        1,
        0,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-0",
        expected[0].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1));
}

#[test]
fn a_non_voter_naming_a_voters_replica_is_refused_as_the_real_binder_refuses_it() {
    // An observer's certificate naming voter 1's replica would be that
    // voter to the link it is keyed by and to every frame's provenance
    // (design Section 10.1). The binder refuses a non-voter peer whose
    // replica is a voter's, and the simulator, holding the same binder,
    // refuses it where the real adapter does: at the acceptor.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let posing =
        f.ca.issue("node-1-observer", r(1), inc(), PeerRole::Observer);
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    for id in f.ids.iter().chain([&posing]) {
        binder.register(id);
    }
    let binder = Arc::new(binder);
    let configs = f
        .ids
        .iter()
        .chain([&posing])
        .map(|id| NodeConfig {
            identity: TestIdentity {
                name: id.name.clone(),
                replica: id.replica,
                incarnation: id.incarnation,
                role: id.role,
                chain: id.chain.clone(),
                key: id.key.clone_key(),
            },
            roots: f.ca.roots(),
            cluster: CLUSTER,
            domain: DOMAIN,
            binder: binder.clone(),
            limits: Limits::default(),
            capabilities: vec![1],
        })
        .collect();
    let mut w = PacketWorld::new([19; 32], configs);

    w.connect(
        2,
        0,
        PeerRole::Observer,
        Some(inc()),
        Lane::Control,
        "node-0",
        f.ids[0].expected(),
    )
    .unwrap();
    w.run_until(20_000, |w| w.nodes_closed(0) > 0);
    assert_eq!(w.connections(0), 0, "the observer took voter 1's name");
    assert!(
        w.take_events(0).into_iter().any(|e| matches!(
            e,
            SimEvent::Closed {
                reason: CloseReason::Rejected(ref m),
                ..
            } if m.contains("NonVoterNamesVoter")
        )),
        "the acceptor refuses it by its role"
    );

    // Voter 1 itself still negotiates.
    w.connect(
        1,
        0,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-0",
        f.ids[0].expected(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1));
}

/// What one voter's stream of frames to another cost under a link's
/// faults: virtual time to move them all, and what the sender's QUIC
/// counted.
#[derive(Debug)]
struct Moved {
    ticks: u64,
    lost: u64,
    congestion_events: u64,
    dropped: u64,
    /// Acknowledgement frames both ends sent.
    acks: u64,
}

/// Voter 0 sends voter 1 `frames` evidence frames of a kilobyte, one a
/// millisecond, and voter 1 answers each with a small one: a peer lane
/// under steady load. A frame the lane's queue refuses is offered again
/// a millisecond later. Returns once both ends have every frame.
fn steady(f: &Fixture, seed: u8, faults: LinkFaults, limits: Limits, frames: usize) -> Moved {
    stream(f, seed, faults, limits, frames, true)
}

/// As [`steady`], with voter 1 answering each frame only if `answers`:
/// without, voter 1 sends nothing but acknowledgements.
fn stream(
    f: &Fixture,
    seed: u8,
    faults: LinkFaults,
    limits: Limits,
    frames: usize,
    answers: bool,
) -> Moved {
    let (mut w, expected) = registered_world(f, seed, limits);
    w.set_default_faults(faults);
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
    let start = w.tick();
    let mut sent = 0;
    let offer = |w: &mut PacketWorld, from: usize, to: u8, bytes: Vec<u8>| loop {
        match w.send(
            from,
            r(to),
            inc(),
            Lane::Control,
            DOMAIN,
            evidence_frame(&bytes).unwrap(),
        ) {
            Ok(()) => return,
            Err(SendError::QueueFull { .. } | SendError::TooManyGroups { .. }) => {
                let t = w.tick();
                w.advance_to(t + 1);
            }
            Err(e) => panic!("{e:?}"),
        }
    };
    // Frame `n` is offered at `start + n`, a frame each millisecond
    // whatever the transport's wakeups, so every setting compared gets
    // the same offered load.
    while sent < frames {
        w.advance_to(start + sent as u64);
        let mut big = vec![0xa0; 1000];
        big[..8].copy_from_slice(&(sent as u64).to_be_bytes());
        offer(&mut w, 0, 1, big);
        if answers {
            let mut small = vec![0xb0; 40];
            small[..8].copy_from_slice(&(sent as u64).to_be_bytes());
            offer(&mut w, 1, 0, small);
        }
        sent += 1;
    }
    let answered = if answers { frames } else { 0 };
    let done = |w: &PacketWorld| {
        let o = w.visible_outcome();
        o.get(&(1, r(0), Lane::Control)).map_or(0, Vec::len) == frames
            && o.get(&(0, r(1), Lane::Control)).map_or(0, Vec::len) == answered
    };
    assert!(w.run_until(600_000, done), "every frame arrives");
    let paths = w.path_stats(0);
    assert_eq!(paths.len(), 1, "one connection");
    let acks = (0..2)
        .flat_map(|n| w.connection_stats(n))
        .map(|s| s.frame_tx.acks)
        .sum();
    Moved {
        ticks: w.tick() - start,
        lost: paths[0].lost_packets,
        congestion_events: paths[0].congestion_events,
        dropped: w.datagrams().1,
        acks,
    }
}

/// Two voters joined by a control lane that voter 0 dialed, over a link of
/// `delay` ticks each way.
fn far_apart(f: &Fixture, seed: u8, delay: u64) -> PacketWorld {
    let (mut w, expected) = registered_world(f, seed, Limits::default());
    w.set_default_faults(LinkFaults {
        delay_min: delay,
        delay_max: delay,
        ..LinkFaults::default()
    });
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
    w
}

/// Queue a frame of each of these lengths from `from` to `to`, its number
/// first in it.
fn queue(w: &mut PacketWorld, from: usize, to: u8, lengths: &[usize]) {
    for (i, len) in lengths.iter().enumerate() {
        let mut payload = vec![0xa0; *len];
        payload[0] = i as u8;
        w.send(
            from,
            r(to),
            inc(),
            Lane::Control,
            DOMAIN,
            evidence_frame(&payload).unwrap(),
        )
        .unwrap();
    }
}

/// The numbers of the first `n` frames `node` gets, as they come.
fn numbers(w: &mut PacketWorld, node: usize, n: usize) -> Vec<u8> {
    let mut got = Vec::new();
    assert!(
        w.run_until(60_000, |w| w
            .visible_outcome()
            .iter()
            .filter(|((at, _, _), _)| *at == node)
            .map(|(_, frames)| frames.len())
            .sum::<usize>()
            >= n),
        "{n} frames arrive"
    );
    for e in w.take_events(node) {
        if let SimEvent::PeerFrame { payload, .. } = e {
            got.push(payload[0]);
        }
    }
    got
}

/// Each frame here is a stream of its own. QUIC would send a packet of
/// each in turn, and every short frame would arrive while the long ones
/// before it were still coming. A follower can do nothing with a frame of
/// the log that arrives before the one it follows.
#[test]
fn a_short_frame_does_not_overtake_a_long_one_before_it() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut w = far_apart(&f, 21, 40);
    let lengths = [200_000, 100, 200_000, 100, 20_000, 200_000, 100, 100];
    for (from, to) in [(0, 1), (1, 0)] {
        queue(&mut w, from, to, &lengths);
        assert_eq!(
            numbers(&mut w, usize::from(to), lengths.len()),
            (0..lengths.len() as u8).collect::<Vec<_>>(),
            "from {from} to {to}"
        );
    }
}

/// The first frame's first packet is lost with two megabytes queued behind
/// it. It is sent again as soon as it is known to be lost, before the rest
/// of what is queued: at the end of the queue it would arrive last.
#[test]
fn what_was_lost_of_a_frame_is_sent_before_the_frames_after_it() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut w = far_apart(&f, 22, 40);
    let mut lengths = vec![4_000];
    lengths.extend([100_000; 20]);
    w.drop_next(0, 1, 1);
    queue(&mut w, 0, 1, &lengths);
    let got = numbers(&mut w, 1, lengths.len());
    assert_eq!(w.datagrams().1, 1, "one packet was lost");
    let at = got.iter().position(|n| *n == 0).unwrap();
    assert!(
        at <= 2,
        "the first frame arrived after {at} others: {got:?}"
    );
}

/// A frame as long as the log's longest crosses a path that has carried as
/// much before in one go, not a stream window at a time with a round trip
/// for each.
#[test]
fn a_long_frame_does_not_wait_for_the_stream_window() {
    const DELAY: u64 = 40;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut w = far_apart(&f, 23, DELAY);
    // The congestion window opens over these.
    for _ in 0..6 {
        queue(&mut w, 1, 0, &[1_000_000]);
        numbers(&mut w, 0, 1);
    }
    let start = w.tick();
    queue(&mut w, 1, 0, &[1_000_000]);
    numbers(&mut w, 0, 1);
    let took = w.tick() - start;
    assert!(took < 4 * DELAY, "it took {took} ms, {DELAY} each way");
}

/// A link whose delay jitters reorders datagrams and loses none (#98's
/// +jitter10 cell, here in virtual time). At QUIC's thresholds the
/// sender calls lost what is only late, cuts its window for it, and
/// moves the same frames many times slower; with loss called by time
/// alone ([`Reordering::BY_TIME`]) it calls a tenth as many lost at most
/// (here none, against QUIC's 199) and moves the frames many times
/// sooner (1.1 s against 29.6 s). On the
/// same link with real loss that setting still finds the losses, and
/// every frame arrives.
#[test]
fn a_jittered_link_that_loses_nothing_is_not_called_lossy_when_loss_is_by_time() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    // One-way delay 50 ms with uniform jitter of 10 either side: a
    // standard deviation near 12% of the delay.
    let jitter = LinkFaults {
        delay_min: 40,
        delay_max: 60,
        ..LinkFaults::default()
    };
    let frames = 1000;
    // Without the window's floor, which hides most of what a cut costs.
    let thresholds = |reordering| Limits {
        reordering,
        window_floor: 0,
        ..Limits::node()
    };
    let quic = steady(&f, 2, jitter, thresholds(Reordering::QUIC), frames);
    let by_time = steady(&f, 2, jitter, thresholds(Reordering::BY_TIME), frames);
    assert_eq!(
        (quic.dropped, by_time.dropped),
        (0, 0),
        "the link loses nothing"
    );
    // The hypothesis, reproduced: reordering alone is called loss.
    assert!(
        quic.lost >= 50 && quic.congestion_events >= 20,
        "QUIC's thresholds call reordering loss: {quic:?}"
    );
    assert!(
        by_time.lost * 10 <= quic.lost && by_time.congestion_events * 10 <= quic.congestion_events,
        "loss by time calls a tenth as many lost at most: {by_time:?} against {quic:?}"
    );
    assert!(
        by_time.ticks * 3 <= quic.ticks,
        "and moves the frames at least three times sooner: {by_time:?} against {quic:?}"
    );

    // Real loss on the same link is still found, and recovered.
    let lossy = LinkFaults {
        loss_ppm: 10_000,
        ..jitter
    };
    let found = steady(&f, 2, lossy, thresholds(Reordering::BY_TIME), frames);
    assert!(found.dropped > 0 && found.lost > 0, "{found:?}");
}

/// At 1% loss over a long round trip, a controller that reads every loss
/// as congestion cannot carry a peer lane's steady load: each loss cuts
/// its window, and the frames queue behind it. BBR does not cut its
/// window for a loss, and carries the same load in a fraction of the
/// time. Both call loss by time alone, so neither takes reordering for
/// loss: the difference is the controller (`COORDD_CONGESTION`).
#[test]
fn at_one_percent_loss_bbr_carries_a_steady_load_that_cubic_falls_behind() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    // A constant 70 ms round trip that loses one datagram in a hundred.
    let lossy = LinkFaults {
        delay_min: 35,
        delay_max: 35,
        loss_ppm: 10_000,
        ..LinkFaults::default()
    };
    // The controllers alone: with the window's floor, CUBIC carries it too.
    let controller = |congestion| Limits {
        congestion,
        reordering: Reordering::BY_TIME,
        window_floor: 0,
        ..Limits::node()
    };
    // Enough frames that CUBIC's cuts outlast its slow start at every seed
    // tried (2 to 6): at 1,000 its time varies too much from seed to seed.
    let frames = 2000;
    let cubic = steady(&f, 2, lossy, controller(Congestion::Cubic), frames);
    let bbr = steady(&f, 2, lossy, controller(Congestion::Bbr), frames);
    assert!(
        cubic.dropped > 0 && bbr.dropped > 0 && cubic.lost > 0 && bbr.lost > 0,
        "both lose datagrams and find the losses: {cubic:?}, {bbr:?}"
    );
    assert!(
        bbr.ticks * 2 <= cubic.ticks,
        "BBR moves the frames at least twice as soon: {bbr:?} against {cubic:?}"
    );
}

/// How late frames were, and what the link and the sender's QUIC counted.
#[derive(Debug)]
struct Late {
    /// The delay beyond the link's own after which 99 of 100 frames had come,
    /// with all before them.
    p99: u64,
    sent: u64,
    lost: u64,
}

/// Voter 0 offers voter 1 a frame of `size` bytes each `every` milliseconds,
/// whatever became of those before, until it offered `frames`.
fn late(
    f: &Fixture,
    faults: LinkFaults,
    window_floor: u64,
    (every, size, frames): (u64, usize, usize),
) -> Late {
    let limits = Limits {
        window_floor,
        ..Limits::node()
    };
    let (mut w, expected) = registered_world(f, 2, limits);
    w.set_default_faults(faults);
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
    let start = w.tick();
    let mut queued = 0;
    let mut came = BTreeMap::new();
    while came.len() < frames {
        // What the lane's queue refuses is offered again the next millisecond.
        while queued < frames && start + queued as u64 * every <= w.tick() {
            let mut bytes = vec![0xa0; size];
            bytes[..8].copy_from_slice(&(queued as u64).to_be_bytes());
            let frame = evidence_frame(&bytes).unwrap();
            if w.send(0, r(1), inc(), Lane::Control, DOMAIN, frame)
                .is_err()
            {
                break;
            }
            queued += 1;
        }
        for e in w.take_events(1) {
            if let SimEvent::PeerFrame { payload, .. } = e {
                let n = u64::from_be_bytes(payload[..8].try_into().unwrap());
                came.insert(n, w.tick());
            }
        }
        let next = w.tick() + 1;
        assert!(next < start + 600_000, "every frame arrives");
        w.advance_to(next);
    }
    // A log takes a frame only after those before it.
    let mut whole = 0;
    let mut late: Vec<u64> = came
        .iter()
        .map(|(n, at)| {
            whole = whole.max(*at);
            whole - (start + n * every) - faults.delay_min
        })
        .collect();
    late.sort_unstable();
    let path = w.path_stats(0)[0];
    Late {
        p99: late[late.len() * 99 / 100],
        sent: path.sent_packets,
        lost: path.lost_packets,
    }
}

/// A link between two voters that is far from full loses a packet now and then.
/// CUBIC cuts its window for each loss and widens it only while it is filled, so
/// the frames fall seconds behind. Over [`WINDOW_FLOOR`] a frame is late by about
/// what it takes to send it again.
#[test]
fn a_link_that_loses_packets_stays_on_time_over_the_window_floor() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let lossy = LinkFaults {
        delay_min: 20,
        delay_max: 20,
        loss_ppm: 10_000,
        ..LinkFaults::default()
    };
    // 500 KB a second: 20 KB a round trip.
    let load = (2, 1000, 3000);
    let without = late(&f, lossy, 0, load);
    let with = late(&f, lossy, WINDOW_FLOOR, load);
    assert!(without.lost > 0 && with.lost > 0, "{without:?}, {with:?}");
    assert!(
        with.p99 <= 120 && with.p99 * 4 <= without.p99,
        "within three round trips, and a quarter as late at most: {with:?} against {without:?}"
    );
}

/// The floor does not flood a path that is full. Offered a fifth more than it
/// carries, a link of 10 Mbit/s with a short queue drops about as little as
/// without a floor. Four times the floor is more than the path and its queue
/// hold, and a good part of what is sent is dropped.
#[test]
fn a_full_link_loses_little_more_for_the_window_floor() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    for queue in [20 * 1024, 64 * 1024] {
        let full = LinkFaults {
            delay_min: 20,
            delay_max: 20,
            rate: 1250,
            queue,
            ..LinkFaults::default()
        };
        let load = (1, 1500, 4000);
        let with = late(&f, full, WINDOW_FLOOR, load);
        assert!(
            with.lost * 100 <= with.sent * 3,
            "a queue of {queue} bytes drops at most 3%: {with:?}"
        );
        let wider = late(&f, full, 4 * WINDOW_FLOOR, load);
        assert!(
            wider.lost * 100 >= wider.sent * 20,
            "a queue of {queue} bytes drops a fifth and more over a wider floor: {wider:?}"
        );
    }
}

/// The floor follows the path's length: between regions 140 ms apart a link that loses
/// packets is as punctual as a near one, and a full one drops as little.
#[test]
fn the_window_floor_is_higher_on_a_long_path() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let far = LinkFaults {
        delay_min: 70,
        delay_max: 70,
        ..LinkFaults::default()
    };
    let lossy = LinkFaults {
        loss_ppm: 10_000,
        ..far
    };
    // 1 MB a second: 140 KB a round trip.
    let late_by = late(&f, lossy, WINDOW_FLOOR, (1, 1000, 3000));
    assert!(
        late_by.lost > 0 && late_by.p99 <= 3 * 140,
        "within three round trips: {late_by:?}"
    );
    for queue in [20 * 1024, 64 * 1024] {
        let full = LinkFaults {
            rate: 1250,
            queue,
            ..far
        };
        let full = late(&f, full, WINDOW_FLOOR, (1, 1500, 4000));
        assert!(
            full.lost * 100 <= full.sent * 5,
            "a queue of {queue} bytes drops at most 5%, as without a floor: {full:?}"
        );
    }
}

/// A link that carries nothing for a second and a half starts over from the
/// controller's own window, as QUIC asks, and has the floor again once a packet
/// got through.
#[test]
fn the_window_floor_is_off_after_persistent_congestion_until_the_path_carries_again() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let (mut w, expected) = registered_world(&f, 2, Limits::node());
    let link = LinkFaults {
        delay_min: 20,
        delay_max: 20,
        ..LinkFaults::default()
    };
    w.set_default_faults(link);
    w.connect(
        0,
        1,
        PeerRole::Voter,
        Some(inc()),
        Lane::Control,
        "node-1",
        expected[1].clone(),
    )
    .unwrap();
    assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
    let start = w.tick();
    let mut least = [u64::MAX; 3];
    for ms in 0..4_000 {
        if ms == 500 {
            w.set_default_faults(LinkFaults { cut: true, ..link });
        }
        if ms == 2_000 {
            w.set_default_faults(link);
        }
        if ms % 10 == 0 {
            let frame = evidence_frame(&[0xa0; 1000]).unwrap();
            let _ = w.send(0, r(1), inc(), Lane::Control, DOMAIN, frame);
        }
        let phase = match ms {
            0..2_000 => 0,
            2_000..3_500 => 1,
            _ => 2,
        };
        least[phase] = least[phase].min(w.path_stats(0)[0].cwnd);
        w.advance_to(start + ms + 1);
    }
    assert!(
        least[0] >= WINDOW_FLOOR && least[1] < WINDOW_FLOOR / 8 && least[2] >= WINDOW_FLOOR,
        "before, as the link comes back, and after: {least:?}"
    );
}

/// The floor is for what carries the protocol between a domain's nodes: at both
/// ends of a voter's control lane and of a collector's unary lane, and neither
/// for a client nor for a bulk transfer.
#[test]
fn the_window_floor_is_for_the_lanes_of_the_protocol_between_nodes() {
    let window = |role: PeerRole, lane: Lane| {
        let f = fixture(&[PeerRole::Voter, role]);
        let (mut w, expected) = registered_world(&f, 2, Limits::node());
        let incarnation = (role == PeerRole::Voter).then(inc);
        w.connect(1, 0, role, incarnation, lane, "node-0", expected[0].clone())
            .unwrap();
        assert!(w.run_until(20_000, |w| w.connections(0) == 1 && w.connections(1) == 1));
        (w.path_stats(0)[0].cwnd, w.path_stats(1)[0].cwnd)
    };
    for (role, lane) in [
        (PeerRole::Voter, Lane::Control),
        (PeerRole::Frontend, Lane::Unary),
    ] {
        let (accepted, dialed) = window(role, lane);
        assert!(
            accepted >= WINDOW_FLOOR && dialed >= WINDOW_FLOOR,
            "{role:?} on {lane:?}: {accepted}, {dialed}"
        );
    }
    for (role, lane) in [
        (PeerRole::Client, Lane::Unary),
        (PeerRole::Voter, Lane::Bulk),
        (PeerRole::Frontend, Lane::Watch),
    ] {
        let (accepted, dialed) = window(role, lane);
        assert!(
            accepted < WINDOW_FLOOR && dialed < WINDOW_FLOOR,
            "{role:?} on {lane:?}: {accepted}, {dialed}"
        );
    }
}

/// With loss called by time alone, the peer is asked to take no special
/// action for an out of order arrival ([`Reordering::peer_threshold`]):
/// on a link that reorders it acknowledges about as often as on one that
/// keeps order. Left at quinn's threshold of 2, it acknowledges at once
/// every arrival that leaves a gap of two, and a jittered link makes
/// many. The stream is one way, so the receiver's acknowledgements go
/// alone rather than riding on frames it sends anyway.
#[test]
fn a_reordering_link_does_not_make_the_peer_acknowledge_sooner_when_loss_is_by_time() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let fixed = LinkFaults {
        delay_min: 50,
        delay_max: 50,
        ..LinkFaults::default()
    };
    let jitter = LinkFaults {
        delay_min: 40,
        delay_max: 60,
        ..LinkFaults::default()
    };
    let by_time = Limits {
        reordering: Reordering::BY_TIME,
        ..Limits::node()
    };
    let frames = 1000;
    let in_order = stream(&f, 2, fixed, by_time, frames, false);
    let reordered = stream(&f, 2, jitter, by_time, frames, false);
    eprintln!("acks: in order {in_order:?}, reordered {reordered:?}");
    assert_eq!(
        (in_order.dropped, reordered.dropped),
        (0, 0),
        "the links lose nothing"
    );
    assert!(
        reordered.acks * 4 <= in_order.acks * 5,
        "reordering adds at most a quarter more acknowledgements: \
         {reordered:?} against {in_order:?}"
    );
}

/// A dialer whose first flight is lost sends it again at its probe
/// timeout, which before any round trip is measured is three initial
/// round trips. quinn's initial round trip is 333 ms, so a lost first
/// flight costs about a second; set to the path's own
/// (`Limits::initial_rtt`, `COORDD_INITIAL_RTT`), it costs three round
/// trips.
#[test]
fn a_lost_first_flight_is_sent_again_sooner_at_the_paths_initial_round_trip() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let link = LinkFaults {
        delay_min: 35,
        delay_max: 35,
        ..LinkFaults::default()
    };
    let connect = |initial_rtt: Option<Duration>| {
        let limits = Limits {
            initial_rtt,
            ..Limits::node()
        };
        let (mut w, expected) = registered_world(&f, 2, limits);
        w.set_default_faults(link);
        // The dialer's first datagram, its Initial, is lost.
        w.drop_next(0, 1, 1);
        let start = w.tick();
        w.connect(
            0,
            1,
            PeerRole::Voter,
            Some(inc()),
            Lane::Control,
            "node-1",
            expected[1].clone(),
        )
        .unwrap();
        while !(w.connections(0) == 1 && w.connections(1) == 1) {
            assert!(w.tick() - start < 20_000, "the dialer connects");
            let t = w.tick();
            w.advance_to(t + 1);
        }
        assert_eq!(w.datagrams().1, 1, "only the first flight was lost");
        w.tick() - start
    };
    let quinns = connect(None);
    let paths = connect(Some(Duration::from_millis(70)));
    eprintln!("connected after a lost first flight: quinn's {quinns} ms, the path's {paths} ms");
    assert!(
        quinns >= 999,
        "at quinn's 333 ms, the first flight goes again after three: {quinns} ms"
    );
    assert!(
        paths * 2 <= quinns,
        "at the path's 70 ms it goes again at least twice as soon: {paths} ms against {quinns} ms"
    );
}

#[test]
fn a_replicas_lanes_share_one_queued_budget_as_in_production() {
    // Production holds a destination's queued bytes in its link, across
    // the replica's lanes (#312 finding 5; #406 review). A frame queued
    // on one lane leaves the other lane only what is left.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut limits = Limits::default();
    limits.budget.queued_bytes = 64 * 1024;
    limits.budget.control_reserve = 0;
    for lane in [Lane::Control, Lane::Bulk] {
        limits.lanes[lane.index()].max_uni_streams = 1;
    }
    let (mut w, expected) = registered_world(&f, 13, limits);
    for lane in [Lane::Control, Lane::Bulk] {
        w.connect(
            0,
            1,
            PeerRole::Voter,
            Some(inc()),
            lane,
            "node-1",
            expected[1].clone(),
        )
        .unwrap();
    }
    assert!(w.run_until(20_000, |w| w.connections(0) == 2 && w.connections(1) == 2));
    let frame = |fill: u8| evidence_frame(&vec![fill; 40 * 1024]).unwrap();
    // Node 1 stops reading both lanes, and each lane's one stream is
    // taken: what is sent next stays queued.
    w.stall(1, Lane::Control);
    w.stall(1, Lane::Bulk);
    for lane in [Lane::Control, Lane::Bulk] {
        w.send(0, r(1), inc(), lane, DOMAIN, frame(0)).unwrap();
    }
    w.run_until(2_000, |_| false);
    w.send(0, r(1), inc(), Lane::Bulk, DOMAIN, frame(1))
        .unwrap();
    assert!(
        matches!(
            w.send(0, r(1), inc(), Lane::Control, DOMAIN, frame(2)),
            Err(SendError::QueueFull {
                lane: Lane::Control
            })
        ),
        "the second lane found the replica's queued bytes spent"
    );
    // Once bulk drains and its queued frame goes to a stream, the
    // control frame is admitted.
    w.resume(1, Lane::Bulk);
    assert!(w.run_until(60_000, |w| {
        w.visible_outcome()
            .get(&(1, r(0), Lane::Bulk))
            .is_some_and(|v| v.len() == 2)
    }));
    w.send(0, r(1), inc(), Lane::Control, DOMAIN, frame(2))
        .unwrap();
}
