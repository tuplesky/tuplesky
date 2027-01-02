//! task-30 and task-31 acceptance on real loopback endpoints: role and
//! lane negotiation with bound provenance; malformed frames and origin,
//! role, lane, version and identity mismatches fail closed; no
//! application 0-RTT; a transport completion is never durability or
//! establishment; bounded shutdown and stream limits; sparse connections
//! only where asked; a stalled bulk consumer cannot starve control; the
//! destination budget is shared across lanes with a control reserve;
//! oversize frames are refused before buffering; fan-out admits each
//! destination on its own; queue wait, credit wait and RTT are distinct.

use std::sync::Arc;
use std::time::Duration;

use coord_transport::{
    ALPN_API, ALPN_PEER, BIND_REFUSED, BudgetLimits, Class, CloseCode, CloseReason, Destination,
    Lane, LaneLimits, Limits, RequestError, SendError, Transport, TransportError, TransportEvent,
    evidence_frame,
};
use coord_transport_testkit::{TestBinder, TestCa, TestIdentity};
use coord_types::ids::{ClusterId, DomainId, ReplicaId, ReplicaIncarnation};
use coord_types::wire_v1::{
    BoundedVec, COLLECTOR_SUBMIT_RELAYED_VERSION, COLLECTOR_SUBMIT_VERSION, CloseV1, HEADER_LEN,
    HelloV1, KIND_COLLECTOR_SUBMIT, KIND_SESSION_BIND, KIND_SESSION_BIND_ACK, MessageV1, PeerRole,
    SESSION_BIND_VERSION, encode_frame,
};
use quinn::crypto::rustls::QuicClientConfig;
use tokio::time::timeout;

const CLUSTER: ClusterId = ClusterId([1; 16]);
const DOMAIN: DomainId = DomainId([2; 16]);
const OTHER_DOMAIN: DomainId = DomainId([3; 16]);

fn r(i: u8) -> ReplicaId {
    ReplicaId([i; 16])
}

fn inc(n: u64) -> ReplicaIncarnation {
    ReplicaIncarnation::new(n).unwrap()
}

fn limits() -> Limits {
    Limits {
        handshake_timeout: Duration::from_secs(3),
        frame_timeout: Duration::from_secs(3),
        idle_timeout: Duration::from_secs(5),
        keep_alive: Duration::from_millis(500),
        ..Limits::default()
    }
}

struct Fixture {
    ca: TestCa,
    binder: Arc<TestBinder>,
    ids: Vec<TestIdentity>,
}

fn fixture(roles: &[PeerRole]) -> Fixture {
    let ca = TestCa::new();
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    let ids: Vec<TestIdentity> = roles
        .iter()
        .enumerate()
        .map(|(i, role)| ca.issue(&format!("node-{i}"), r(i as u8), inc(1), *role))
        .collect();
    for id in &ids {
        binder.register(id);
    }
    Fixture {
        ca,
        binder: Arc::new(binder),
        ids,
    }
}

/// The same, with a binder that reports a credential deadline (task-58).
fn fixture_expiring(roles: &[PeerRole], expires_at: Option<u64>) -> Fixture {
    let mut f = fixture(roles);
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    for id in &f.ids {
        binder.register(id);
    }
    if let Some(at) = expires_at {
        binder = binder.expiring_at(at);
    }
    f.binder = Arc::new(binder);
    f
}

fn bind_with(f: &Fixture, i: usize, limits: Limits) -> Transport {
    let local = f.ids[i].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]);
    Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        local,
        f.binder.clone(),
        limits,
    )
    .unwrap()
}

fn bind(f: &Fixture, i: usize) -> Transport {
    bind_with(f, i, limits())
}

async fn event(t: &mut Transport) -> TransportEvent {
    timeout(Duration::from_secs(5), t.next_event())
        .await
        .expect("event within deadline")
        .expect("endpoint alive")
}

async fn event_in(t: &mut Transport, lane: Lane) -> TransportEvent {
    timeout(Duration::from_secs(5), t.next_event_in(lane))
        .await
        .expect("event within deadline")
        .expect("endpoint alive")
}

async fn connect_lane(from: &Transport, to: &Transport, to_id: &TestIdentity, lane: Lane) {
    let addr = to.local_addr().unwrap();
    from.connect(
        addr,
        &to_id.name,
        PeerRole::Voter,
        Some(inc(1)),
        lane,
        to_id.expected(),
    )
    .await
    .unwrap();
}

fn dest(i: u8, lane: Lane) -> Destination {
    Destination::Replica {
        replica: r(i),
        incarnation: inc(1),
        lane,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn voters_negotiate_roles_and_exchange_frames_with_bound_provenance() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    let c = bind(&f, 2);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    match event(&mut a).await {
        TransportEvent::Connected {
            class,
            lane,
            identity,
            ..
        } => {
            assert_eq!(class, Class::Peer);
            assert_eq!(lane, Lane::Control);
            assert_eq!(identity.replica, Some(r(1)));
            assert_eq!(identity.incarnation, Some(inc(1)));
            assert_eq!(identity.role, PeerRole::Voter);
            assert_eq!(
                identity.capabilities,
                vec![
                    1,
                    2,
                    Lane::Control.capability(),
                    coord_transport::CAPABILITY_FRAMES_PER_STREAM
                ],
                "granted intersection plus the lane, and several frames a stream"
            );
        }
        other => panic!("{other:?}"),
    }
    match event(&mut b).await {
        TransportEvent::Connected { identity, lane, .. } => {
            assert_eq!(identity.replica, Some(r(0)));
            assert_eq!(lane, Lane::Control);
        }
        other => panic!("{other:?}"),
    }
    // A frame each way over the one connection; provenance is what
    // negotiation bound, not what the frame claims.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"vote-from-a").unwrap(),
    )
    .unwrap();
    match event(&mut b).await {
        TransportEvent::PeerFrame {
            provenance,
            lane,
            kind,
            payload,
            ..
        } => {
            assert_eq!(provenance.from(), r(0));
            assert_eq!(provenance.incarnation(), inc(1));
            assert_eq!(provenance.role(), PeerRole::Voter);
            assert_eq!(lane, Lane::Control);
            assert_eq!(kind, coord_transport::KIND_PEER_EVIDENCE);
            assert_eq!(payload, b"vote-from-a");
        }
        other => panic!("{other:?}"),
    }
    b.send(
        dest(0, Lane::Control),
        DOMAIN,
        evidence_frame(b"ack-from-b").unwrap(),
    )
    .unwrap();
    match event(&mut a).await {
        TransportEvent::PeerFrame {
            provenance,
            payload,
            ..
        } => {
            assert_eq!(provenance.from(), r(1));
            assert_eq!(payload, b"ack-from-b");
        }
        other => panic!("{other:?}"),
    }
    // Sparse: nothing dialed the third voter, and it dialed nobody; the
    // bulk lane to b was never opened either.
    assert_eq!(a.connections(), 1);
    assert_eq!(b.connections(), 1);
    assert_eq!(c.connections(), 0);
    assert_eq!(
        a.send(
            dest(2, Lane::Control),
            DOMAIN,
            evidence_frame(b"x").unwrap()
        ),
        Err(SendError::NotConnected)
    );
    assert_eq!(
        a.send(dest(1, Lane::Bulk), DOMAIN, evidence_frame(b"x").unwrap()),
        Err(SendError::NotConnected)
    );
    // A voter may not open a unary lane.
    let err = a
        .connect(
            b.local_addr().unwrap(),
            &f.ids[1].name,
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Unary,
            f.ids[1].expected(),
        )
        .await;
    assert!(matches!(
        err,
        Err(TransportError::LaneNotAdmitted(Lane::Unary))
    ));
    let stats = a.stats(r(1), inc(1), Lane::Control).unwrap();
    assert_eq!(stats.frames, 1);
    assert_eq!(stats.queue_wait.count, 1);
    assert_eq!(stats.credit_wait.count, 1);
    // The node's peer totals (task-d62): a frame each way, a stream each,
    // its bytes the frame's on both ends, and the refused sends above
    // never reached a link.
    let (to_b, to_a) = (
        evidence_frame(b"vote-from-a").unwrap().len() as u64,
        evidence_frame(b"ack-from-b").unwrap().len() as u64,
    );
    let sent = a.peer_traffic();
    assert_eq!(
        (
            sent.sent_frames,
            sent.sent_streams,
            sent.sent_bytes,
            sent.sent_lost
        ),
        (1, 1, to_b, 0)
    );
    assert_eq!(
        (
            sent.received_frames,
            sent.received_streams,
            sent.received_bytes
        ),
        (1, 1, to_a)
    );
    let heard = b.peer_traffic();
    assert_eq!((heard.received_frames, heard.received_bytes), (1, to_b));
    assert_eq!((heard.sent_frames, heard.sent_bytes), (1, to_a));
    assert_eq!(c.peer_traffic(), coord_transport::PeerTraffic::default());
}

/// A node keeps the window of its links to the other nodes above
/// [`coord_transport::WINDOW_FLOOR`], on the lanes that carry the protocol:
/// whoever dialed, since an accepted connection gets it with its `Hello`. A
/// client's link has it at neither end.
#[tokio::test(flavor = "multi_thread")]
async fn a_nodes_links_have_the_window_floor_at_both_ends() {
    let f = fixture(&[
        PeerRole::Voter,
        PeerRole::Voter,
        PeerRole::Frontend,
        PeerRole::Client,
    ]);
    let node = || Limits {
        window_floor: coord_transport::WINDOW_FLOOR,
        ..limits()
    };
    let mut a = bind_with(&f, 0, node());
    let mut b = bind_with(&f, 1, node());
    let frontend = bind_with(&f, 2, node());
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    connect_lane(&a, &b, &f.ids[1], Lane::Bulk).await;
    for _ in 0..2 {
        drained(&mut a).await;
        drained(&mut b).await;
    }
    // A client has none at its own end either, whatever limits it was given.
    let client = bind_with(&f, 3, node());
    for (caller, role) in [(&frontend, PeerRole::Frontend), (&client, PeerRole::Client)] {
        caller
            .connect(
                a.local_addr().unwrap(),
                &f.ids[0].name,
                role,
                None,
                Lane::Unary,
                f.ids[0].expected(),
            )
            .await
            .expect("the caller connected");
        drained(&mut a).await;
    }
    let of = [&a, &b, &frontend, &client].map(Transport::path_readings);
    let readings = of.concat();
    let mut seen: Vec<_> = readings
        .iter()
        .map(|p| (p.lane, p.accepted, p.cwnd >= coord_transport::WINDOW_FLOOR))
        .collect();
    seen.sort_unstable();
    assert_eq!(
        seen,
        [
            (Lane::Control, false, true),
            (Lane::Control, true, true),
            (Lane::Unary, false, false), // The client's own end.
            (Lane::Unary, false, true),
            (Lane::Unary, true, true),
            (Lane::Bulk, false, false),
            (Lane::Bulk, true, false),
        ]
    );
}

/// Each open connection's path as QUIC estimates it (the lead's item 2 on
/// #185): read for a link to a voter and for a collector's link, never
/// for a client's, which are as many as the callers.
#[tokio::test(flavor = "multi_thread")]
async fn path_readings_cover_voters_and_collectors_but_not_clients() {
    let f = fixture(&[
        PeerRole::Voter,
        PeerRole::Voter,
        PeerRole::Client,
        PeerRole::Frontend,
    ]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    let client = bind(&f, 2);
    let frontend = bind(&f, 3);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    drained(&mut a).await;
    drained(&mut b).await;
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"vote").unwrap(),
    )
    .unwrap();
    match event(&mut b).await {
        TransportEvent::PeerFrame { payload, .. } => assert_eq!(payload, b"vote"),
        other => panic!("{other:?}"),
    }
    for (caller, role) in [(&client, PeerRole::Client), (&frontend, PeerRole::Frontend)] {
        caller
            .connect(
                a.local_addr().unwrap(),
                &f.ids[0].name,
                role,
                None,
                Lane::Unary,
                f.ids[0].expected(),
            )
            .await
            .expect("the caller connected");
        drained(&mut a).await;
    }

    // The voter reads its link to the other voter, then the collector's
    // connection it accepted; the client's is not read.
    let readings = a.path_readings();
    assert_eq!(readings.len(), 2, "{readings:?}");
    let peer = &readings[0];
    assert_eq!(
        (
            peer.class,
            peer.lane,
            peer.role,
            peer.replica,
            peer.accepted
        ),
        (
            Class::Peer,
            Lane::Control,
            PeerRole::Voter,
            Some(r(1)),
            false
        )
    );
    assert!(
        peer.sent_packets > 0 && peer.rtt > Duration::ZERO && peer.cwnd > 0,
        "{peer:?}"
    );
    let collector = &readings[1];
    assert_eq!(
        (
            collector.class,
            collector.lane,
            collector.role,
            collector.replica,
            collector.accepted
        ),
        (Class::Api, Lane::Unary, PeerRole::Frontend, None, true)
    );
    assert!(collector.sent_packets > 0, "{collector:?}");
    // The collector reads its link to the voter, named by the voter's
    // replica: the connection a relay to the leader goes on.
    let dialed = frontend.path_readings();
    assert_eq!(dialed.len(), 1, "{dialed:?}");
    assert_eq!(
        (
            dialed[0].class,
            dialed[0].role,
            dialed[0].replica,
            dialed[0].accepted
        ),
        (Class::Api, PeerRole::Voter, Some(r(0)), false)
    );
    // What is left out is by the other end's role: a client reads its own
    // link to the voter.
    assert_eq!(client.path_readings().len(), 1);
}

/// A raw client endpoint presenting `id`'s certificate, for driving the
/// acceptor with hand-built frames.
fn raw_client(f: &Fixture, id: &TestIdentity, alpn: &[u8]) -> quinn::Endpoint {
    raw_client_with(f, id, alpn, Arc::new(quinn::TransportConfig::default()))
}

fn raw_client_with(
    f: &Fixture,
    id: &TestIdentity,
    alpn: &[u8],
    transport: Arc<quinn::TransportConfig>,
) -> quinn::Endpoint {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(f.ca.roots())
        .with_client_auth_cert(id.chain.clone(), id.key.clone_key())
        .unwrap();
    client.alpn_protocols = vec![alpn.to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    let mut config =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(client).unwrap()));
    config.transport_config(transport);
    endpoint.set_default_client_config(config);
    endpoint
}

fn hello_with(
    role: PeerRole,
    cluster: ClusterId,
    incarnation: Option<ReplicaIncarnation>,
    capabilities: Vec<u16>,
) -> Vec<u8> {
    MessageV1::Hello(HelloV1 {
        role,
        cluster_id: cluster,
        domain_id: DOMAIN,
        incarnation,
        capabilities: BoundedVec::new(capabilities).unwrap(),
    })
    .encode()
    .unwrap()
}

fn hello(role: PeerRole, cluster: ClusterId, incarnation: Option<ReplicaIncarnation>) -> Vec<u8> {
    hello_with(
        role,
        cluster,
        incarnation,
        vec![1, Lane::Control.capability()],
    )
}

/// Send `first` as the first control frame and return how the acceptor
/// closed the connection.
async fn first_frame(
    f: &Fixture,
    id: &TestIdentity,
    alpn: &[u8],
    acceptor: &mut Transport,
    first: Vec<u8>,
) -> CloseReason {
    first_frame_ending(f, id, alpn, acceptor, first, false).await
}

async fn first_frame_ending(
    f: &Fixture,
    id: &TestIdentity,
    alpn: &[u8],
    acceptor: &mut Transport,
    first: Vec<u8>,
    finish: bool,
) -> CloseReason {
    let client = raw_client(f, id, alpn);
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&first).await.unwrap();
    if finish {
        send.finish().unwrap();
    }
    loop {
        match event(acceptor).await {
            TransportEvent::Closed { reason, .. } => return reason,
            TransportEvent::Connected { .. } => panic!("must not connect"),
            _ => {}
        }
    }
}

/// A collector's link to a voter is granted progress reports beside its
/// freshness asks (task-d172), and the collector can tell: it sends them
/// only where this holds, so a voter of an older build, which closes the
/// connection on a freshness frame of a version it does not know, never
/// gets one. A link between voters is not granted it.
#[tokio::test(flavor = "multi_thread")]
async fn a_collectors_link_is_granted_progress_reports_and_a_voters_is_not() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Frontend]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    let frontend = bind(&f, 2);
    let progress = coord_types::wire_v1::CAPABILITY_FRESHNESS_PROGRESS;
    assert!(
        !frontend.grants(r(0), inc(1), Lane::Unary, progress),
        "no link yet"
    );
    frontend
        .connect(
            a.local_addr().unwrap(),
            &f.ids[0].name,
            PeerRole::Frontend,
            None,
            Lane::Unary,
            f.ids[0].expected(),
        )
        .await
        .expect("the collector connected");
    drained(&mut a).await;
    assert!(frontend.grants(r(0), inc(1), Lane::Unary, progress));
    assert!(
        !frontend.grants(r(0), inc(1), Lane::Bulk, progress),
        "no such lane"
    );
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    drained(&mut a).await;
    drained(&mut b).await;
    assert!(a.linked(r(1), inc(1), Lane::Control));
    assert!(
        !a.grants(r(1), inc(1), Lane::Control, progress),
        "voters never send them"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_frames_and_mismatches_fail_closed() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    let voter = &f.ids[1];
    // A stream that ends inside the header is truncated; one that stalls
    // there hits the negotiation deadline. Neither dispatches anything.
    let reason = first_frame_ending(&f, voter, ALPN_PEER, &mut acceptor, vec![0xff; 3], true).await;
    assert!(
        matches!(reason, CloseReason::Malformed(ref m) if m.contains("Truncated")),
        "{reason:?}"
    );
    let reason = first_frame(&f, voter, ALPN_PEER, &mut acceptor, vec![0xff; 3]).await;
    assert_eq!(reason, CloseReason::Timeout);
    // A header whose length is below the minimum is malformed before any
    // payload is read; one above the class limit likewise.
    let mut short = Vec::new();
    short.extend_from_slice(&2u32.to_be_bytes());
    short.extend_from_slice(&0x0001u16.to_be_bytes());
    short.extend_from_slice(&1u16.to_be_bytes());
    let reason = first_frame(&f, voter, ALPN_PEER, &mut acceptor, short).await;
    assert!(
        matches!(reason, CloseReason::Malformed(ref m) if m.contains("LengthBelowMinimum")),
        "{reason:?}"
    );
    let mut oversize = Vec::new();
    oversize.extend_from_slice(&(64 * 1024 + 1u32).to_be_bytes());
    oversize.extend_from_slice(&0x0001u16.to_be_bytes());
    oversize.extend_from_slice(&1u16.to_be_bytes());
    let reason = first_frame(&f, voter, ALPN_PEER, &mut acceptor, oversize).await;
    assert!(
        matches!(reason, CloseReason::Malformed(ref m) if m.contains("LengthAboveClassLimit")),
        "{reason:?}"
    );
    // A well-formed frame of another kind first.
    let not_hello = encode_frame(0x0102, 1, &[0u8; 4]).unwrap();
    let reason = first_frame(&f, voter, ALPN_PEER, &mut acceptor, not_hello).await;
    assert!(matches!(reason, CloseReason::Malformed(_)), "{reason:?}");
    // Unsupported schema version of Hello.
    let mut wrong_version = hello(PeerRole::Voter, CLUSTER, Some(inc(1)));
    wrong_version[HEADER_LEN - 2..HEADER_LEN].copy_from_slice(&2u16.to_be_bytes());
    let reason = first_frame(&f, voter, ALPN_PEER, &mut acceptor, wrong_version).await;
    assert!(
        matches!(reason, CloseReason::Malformed(ref m) if m.contains("UnsupportedVersion")),
        "{reason:?}"
    );
    // Wrong cluster.
    let reason = first_frame(
        &f,
        voter,
        ALPN_PEER,
        &mut acceptor,
        hello(PeerRole::Voter, ClusterId([9; 16]), Some(inc(1))),
    )
    .await;
    assert_eq!(reason, CloseReason::Rejected("cluster".into()));
    // A peer role on the API ALPN, and a missing incarnation.
    let reason = first_frame(
        &f,
        voter,
        ALPN_API,
        &mut acceptor,
        hello(PeerRole::Voter, CLUSTER, Some(inc(1))),
    )
    .await;
    assert_eq!(reason, CloseReason::Rejected("role class".into()));
    let reason = first_frame(
        &f,
        voter,
        ALPN_PEER,
        &mut acceptor,
        hello(PeerRole::Voter, CLUSTER, None),
    )
    .await;
    assert_eq!(reason, CloseReason::Rejected("incarnation".into()));
    // No lane, two lanes, or a lane the role may not open.
    for caps in [
        vec![1],
        vec![Lane::Control.capability(), Lane::Bulk.capability()],
        vec![Lane::Unary.capability()],
    ] {
        let reason = first_frame(
            &f,
            voter,
            ALPN_PEER,
            &mut acceptor,
            hello_with(PeerRole::Voter, CLUSTER, Some(inc(1)), caps),
        )
        .await;
        assert!(
            matches!(reason, CloseReason::Rejected(ref m) if m.starts_with("lane")),
            "{reason:?}"
        );
    }
    // A certificate entitled to Frontend claiming Voter, and a certificate
    // the binder never issued.
    let frontend = &f.ids[2];
    let reason = first_frame(
        &f,
        frontend,
        ALPN_PEER,
        &mut acceptor,
        hello(PeerRole::Voter, CLUSTER, Some(inc(1))),
    )
    .await;
    assert!(
        matches!(reason, CloseReason::Rejected(ref m) if m.contains("RoleNotAuthorized")),
        "{reason:?}"
    );
    let stranger = f.ca.issue("stranger", r(7), inc(1), PeerRole::Voter);
    let reason = first_frame(
        &f,
        &stranger,
        ALPN_PEER,
        &mut acceptor,
        hello(PeerRole::Voter, CLUSTER, Some(inc(1))),
    )
    .await;
    assert!(
        matches!(reason, CloseReason::Rejected(ref m) if m.contains("UnknownCertificate")),
        "{reason:?}"
    );
    // An unknown ALPN never reaches negotiation.
    let client = raw_client(&f, voter, b"h3");
    let err = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await;
    assert!(err.is_err(), "alpn mismatch fails the handshake");
    assert_eq!(acceptor.connections(), 0);
    // The outgoing side binds the server's certificate to the expected
    // identity before sending anything: the wrong node is a rejection.
    let dialer = bind(&f, 1);
    let mut wrong = f.ids[0].expected();
    wrong.replica = Some(r(5));
    let err = dialer
        .connect(
            acceptor.local_addr().unwrap(),
            &f.ids[0].name,
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            wrong,
        )
        .await;
    assert!(matches!(err, Err(TransportError::Rejected(_))), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn no_application_zero_rtt() {
    assert_eq!(Transport::tls_profile().max_early_data_size, 0);
    assert!(!Transport::tls_profile().client_early_data);
    assert!(Transport::tls_profile().tls13_only);
    assert!(Transport::tls_profile().peer_mutual_tls);
    assert!(Transport::tls_profile().api_mutual_tls_for_trusted_roles);
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    // A raw client that would use early data if the server allowed it.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(f.ca.roots())
        .with_client_auth_cert(f.ids[1].chain.clone(), f.ids[1].key.clone_key())
        .unwrap();
    client.alpn_protocols = vec![ALPN_PEER.to_vec()];
    client.enable_early_data = true;
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client).unwrap(),
    )));
    let addr = acceptor.local_addr().unwrap();
    // First connection: full handshake, negotiate, then close orderly so a
    // session ticket may be cached.
    let conn = endpoint
        .connect(addr, &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&hello(PeerRole::Voter, CLUSTER, Some(inc(1))))
        .await
        .unwrap();
    assert!(matches!(
        event(&mut acceptor).await,
        TransportEvent::Connected { .. }
    ));
    conn.close(0u32.into(), b"");
    assert!(matches!(
        event(&mut acceptor).await,
        TransportEvent::Closed { .. }
    ));
    // Second connection: 0-RTT is either impossible or rejected by the
    // server; application data never rides early data.
    let connecting = endpoint.connect(addr, &f.ids[0].name).unwrap();
    match connecting.into_0rtt() {
        Err(connecting) => {
            let _ = connecting.await.unwrap();
        }
        Ok((_conn, accepted)) => {
            assert!(!accepted.await, "the server must not accept early data");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn transport_completion_is_not_durability_or_establishment() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let a = bind(&f, 0);
    let mut b = bind(&f, 1);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    // The send is admitted while the receiver has not looked at anything.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"proposal").unwrap(),
    )
    .unwrap();
    let mut kinds = Vec::new();
    for _ in 0..2 {
        kinds.push(match event(&mut b).await {
            // Exhaustive: the event type has no variant a state machine
            // could mistake for a storage completion or an established
            // result; only these exist.
            TransportEvent::Connected { .. } => "connected",
            TransportEvent::PeerFrame { .. } => "frame",
            TransportEvent::ApiRequest { .. } => "request",
            TransportEvent::ApiDelivery { .. } => "delivery",
            TransportEvent::Closed { .. } => "closed",
        });
    }
    assert_eq!(kinds, vec!["connected", "frame"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_is_bounded_and_stream_bounds_hold() {
    // A third identity for the raw client: one connection per lane is a
    // rule now, so a raw dial under r(1)'s identity would displace b's
    // connection instead of standing beside it.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));
    // A one-frame stream with trailing bytes closes the connection.
    let raw = raw_client(&f, &f.ids[2], ALPN_PEER);
    let conn = raw
        .connect(a.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&hello(PeerRole::Voter, CLUSTER, Some(inc(1))))
        .await
        .unwrap();
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    let mut uni = conn.open_uni().await.unwrap();
    let mut frame = evidence_frame(b"x").unwrap();
    frame.extend_from_slice(b"trailing");
    uni.write_all(&frame).await.unwrap();
    uni.finish().unwrap();
    match event(&mut a).await {
        TransportEvent::Closed { reason, .. } => {
            assert!(
                matches!(reason, CloseReason::Malformed(ref m) if m.contains("Trailing")),
                "{reason:?}"
            )
        }
        other => panic!("{other:?}"),
    }
    // Shutdown returns within its deadline even though the peer holds the
    // connection open; the peer observes the close.
    let started = std::time::Instant::now();
    let drained = b.shutdown(Duration::from_secs(2)).await;
    assert!(started.elapsed() < Duration::from_secs(5));
    let _ = drained;
    match event(&mut a).await {
        TransportEvent::Closed { reason, .. } => {
            assert!(
                matches!(
                    reason,
                    CloseReason::PeerClosed { .. } | CloseReason::Transport(_)
                ),
                "{reason:?}"
            )
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(a.connections(), 0);
}

/// Limits that make bulk stall quickly: tiny queues, one bulk stream and
/// a small destination budget with a control reserve.
fn tight_limits() -> Limits {
    let mut l = limits();
    l.event_queue = 2;
    l.lanes[Lane::Bulk.index()] = LaneLimits {
        max_uni_streams: 1,
        queue_depth: 2,
        max_groups: 2,
        ..LaneLimits::BULK
    };
    l.budget = BudgetLimits {
        destination_bytes: 48 * 1024,
        node_bytes: 96 * 1024,
        control_reserve: 16 * 1024,
        max_opens: 8,
        ..BudgetLimits::default()
    };
    l
}

fn bulk_frame(fill: u8) -> Vec<u8> {
    evidence_frame(&vec![fill; 20 * 1024]).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_bulk_consumer_cannot_starve_control_and_the_budget_is_shared() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let a = bind_with(&f, 0, tight_limits());
    let mut b = bind_with(&f, 1, tight_limits());
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    connect_lane(&a, &b, &f.ids[1], Lane::Bulk).await;
    assert_eq!(a.connections(), 2, "one connection per lane");
    assert!(matches!(
        event_in(&mut b, Lane::Control).await,
        TransportEvent::Connected {
            lane: Lane::Control,
            ..
        }
    ));
    assert!(matches!(
        event_in(&mut b, Lane::Bulk).await,
        TransportEvent::Connected {
            lane: Lane::Bulk,
            ..
        }
    ));
    // b never reads its bulk lane again. a pushes bulk until every bound
    // pushes back: the bulk queue refuses, the sender waits on credit and
    // the destination budget never exceeds its shared part.
    let mut refused = 0;
    let mut admitted = 0;
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    while std::time::Instant::now() < deadline {
        match a.send(dest(1, Lane::Bulk), DOMAIN, bulk_frame(0xbb)) {
            Ok(()) => admitted += 1,
            Err(SendError::QueueFull { lane: Lane::Bulk }) => {
                refused += 1;
                if refused > 20 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(
        refused > 0,
        "the bulk queue refused after {admitted} frames"
    );
    let (_, peak) = a.budget_of(r(1), inc(1)).unwrap();
    assert!(peak > 0);
    assert!(
        peak <= 48 * 1024 - 16 * 1024,
        "bulk never took the control reserve: peak {peak}"
    );
    let bulk = a.stats(r(1), inc(1), Lane::Bulk).unwrap();
    assert!(bulk.refused > 0);
    assert!(bulk.queued > 0);
    // Control still flows, promptly, over its own connection and queue,
    // using the reserve the bulk lane cannot touch.
    let started = std::time::Instant::now();
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"vote-while-bulk-stalls").unwrap(),
    )
    .unwrap();
    match event_in(&mut b, Lane::Control).await {
        TransportEvent::PeerFrame { payload, lane, .. } => {
            assert_eq!(lane, Lane::Control);
            assert_eq!(payload, b"vote-while-bulk-stalls");
        }
        other => panic!("{other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(2));
    let control = a.stats(r(1), inc(1), Lane::Control).unwrap();
    assert_eq!(control.refused, 0);
    assert_eq!(control.frames, 1);
    // Waits are measured apart from the RTT: bulk waited for credit while
    // the loopback RTT stayed small.
    assert!(bulk.credit_wait.count >= 1);
    assert!(bulk.queue_wait.count >= 1);
    assert!(control.rtt < Duration::from_secs(1));
    // A frame the bulk lane could never hold is refused up front.
    let huge = evidence_frame(&vec![0u8; 40 * 1024]).unwrap();
    assert!(matches!(
        a.send(dest(1, Lane::Bulk), DOMAIN, huge),
        Err(SendError::TooLarge { .. })
    ));
    // Draining bulk at b lets the backlog through.
    let mut drained = 0;
    while drained < admitted {
        match timeout(Duration::from_secs(5), b.next_event_in(Lane::Bulk)).await {
            Ok(Some(TransportEvent::PeerFrame {
                lane: Lane::Bulk, ..
            })) => drained += 1,
            Ok(Some(_)) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(drained, admitted);
}

#[tokio::test(flavor = "multi_thread")]
async fn fan_out_admits_each_destination_on_its_own_and_groups_share_fairly() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter, PeerRole::Voter]);
    let a = bind_with(&f, 0, tight_limits());
    let mut b = bind_with(&f, 1, tight_limits());
    let mut c = bind_with(&f, 2, tight_limits());
    connect_lane(&a, &b, &f.ids[1], Lane::Bulk).await;
    connect_lane(&a, &c, &f.ids[2], Lane::Bulk).await;
    let _ = event_in(&mut b, Lane::Bulk).await;
    let _ = event_in(&mut c, Lane::Bulk).await;
    // Saturate b's bulk lane (b does not read it); c stays idle.
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
    let mut saturated = false;
    while std::time::Instant::now() < deadline {
        if a.send(dest(1, Lane::Bulk), DOMAIN, bulk_frame(0x11))
            .is_err()
        {
            saturated = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(saturated);
    // Fan-out: b is refused, c is admitted and delivered; the same frame
    // in another group is admitted for b on its own queue (fair share), and
    // a third group is beyond the group bound.
    let out = a.fan_out(
        &[(r(1), inc(1)), (r(2), inc(1))],
        Lane::Bulk,
        DOMAIN,
        &bulk_frame(0x22),
    );
    assert_eq!(out[0], Err(SendError::QueueFull { lane: Lane::Bulk }));
    assert_eq!(out[1], Ok(()));
    match event_in(&mut c, Lane::Bulk).await {
        TransportEvent::PeerFrame { payload, .. } => assert_eq!(payload[0], 0x22),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        a.send(dest(1, Lane::Bulk), OTHER_DOMAIN, bulk_frame(0x33)),
        Ok(())
    );
    assert_eq!(
        a.send(dest(1, Lane::Bulk), DomainId([4; 16]), bulk_frame(0x44)),
        Err(SendError::TooManyGroups { lane: Lane::Bulk })
    );
    // Node-wide accounting covers both destinations.
    let (_, node_peak) = a.node_budget();
    assert!(node_peak > 0 && node_peak <= 96 * 1024);
}

/// Negotiate a raw client by hand and return the live connection. Bytes
/// in `pipelined` follow the hello in the same write, so they arrive in
/// the same read the hello does.
async fn negotiated(
    f: &Fixture,
    id: &TestIdentity,
    alpn: &[u8],
    acceptor: &mut Transport,
    role: PeerRole,
    pipelined: &[u8],
) -> (quinn::Endpoint, quinn::Connection, quinn::SendStream) {
    negotiated_on(f, id, alpn, acceptor, role, Lane::Control, pipelined).await
}

/// The same, on a chosen lane: a role that may not open control has to
/// declare one it may.
async fn negotiated_on(
    f: &Fixture,
    id: &TestIdentity,
    alpn: &[u8],
    acceptor: &mut Transport,
    role: PeerRole,
    lane: Lane,
    pipelined: &[u8],
) -> (quinn::Endpoint, quinn::Connection, quinn::SendStream) {
    let client = raw_client(f, id, alpn);
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    let mut first = hello_with(role, CLUSTER, Some(inc(1)), vec![1, lane.capability()]);
    first.extend_from_slice(pipelined);
    send.write_all(&first).await.unwrap();
    match event(acceptor).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
    (client, conn, send)
}

/// A peer-evidence frame with its kind or version overwritten.
fn evidence_with(kind: u16, version: u16, payload: &[u8]) -> Vec<u8> {
    let mut frame = evidence_frame(payload).unwrap();
    frame[4..6].copy_from_slice(&kind.to_be_bytes());
    frame[6..8].copy_from_slice(&version.to_be_bytes());
    frame
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_streams_carry_only_supported_peer_evidence() {
    // The frame reader checks lengths and class limits, not what a frame
    // is. A negotiated peer sending an unsupported evidence version, or
    // another kind entirely, must not have it emitted as authenticated
    // consensus input.
    for (kind, version) in [
        (coord_transport::KIND_PEER_EVIDENCE, 2u16),
        (0x0100u16, 1u16),
    ] {
        let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
        let mut acceptor = bind(&f, 0);
        let (_client, conn, _control) = negotiated(
            &f,
            &f.ids[1],
            ALPN_PEER,
            &mut acceptor,
            PeerRole::Voter,
            &[],
        )
        .await;
        let mut uni = conn.open_uni().await.unwrap();
        uni.write_all(&evidence_with(kind, version, b"not-evidence"))
            .await
            .unwrap();
        uni.finish().unwrap();
        loop {
            match event(&mut acceptor).await {
                TransportEvent::PeerFrame { .. } => {
                    panic!("{kind:#06x} v{version} reached consensus")
                }
                TransportEvent::Closed { reason, .. } => {
                    assert!(
                        matches!(reason, CloseReason::Malformed(ref m) if m.contains("peer frame")),
                        "{reason:?}"
                    );
                    break;
                }
                _ => {}
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn api_streams_carry_only_client_originated_requests() {
    // A reply, a handshake message or an undecodable payload on an API
    // request stream is a protocol violation at the boundary, not
    // something every consumer downstream has to re-check.
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut acceptor,
        PeerRole::Frontend,
        &[],
    )
    .await;
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&hello(PeerRole::Frontend, CLUSTER, None))
        .await
        .unwrap();
    send.finish().unwrap();
    loop {
        match event(&mut acceptor).await {
            TransportEvent::ApiRequest { .. } => panic!("a hello was dispatched as a request"),
            TransportEvent::Closed { reason, .. } => {
                assert!(
                    matches!(reason, CloseReason::Malformed(ref m) if m.contains("not a request")),
                    "{reason:?}"
                );
                break;
            }
            _ => {}
        }
    }
}

/// A collector's submission is the other undecodable kind an API stream
/// may carry, and the only one whose admission depends on who is asking.
///
/// Its payload carries admission claims minted for somebody else's
/// session, so the stream is open to a principal that may act for other
/// principals and to nobody else. The role that decides is the bound
/// one, from the peer's certificate; the receipt is still minted at the
/// collector boundary, and this only keeps the stream itself out of a
/// client's reach.
#[tokio::test(flavor = "multi_thread")]
async fn a_submission_stream_is_open_to_a_collector_and_to_nobody_else() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend, PeerRole::Client]);
    let mut acceptor = bind(&f, 0);

    // A collector's submission arrives as a request frame, undecoded.
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut acceptor,
        PeerRole::Frontend,
        &[],
    )
    .await;
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(
        &encode_frame(
            KIND_COLLECTOR_SUBMIT,
            COLLECTOR_SUBMIT_VERSION,
            &[0x02, 0xaa, 0xbb],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    send.finish().unwrap();
    loop {
        match event(&mut acceptor).await {
            TransportEvent::ApiRequest {
                frame, identity, ..
            } => {
                assert_eq!(frame.kind, KIND_COLLECTOR_SUBMIT);
                assert_eq!(identity.role, PeerRole::Frontend);
                break;
            }
            TransportEvent::Closed { reason, .. } => panic!("submission refused: {reason:?}"),
            _ => {}
        }
    }

    // The same frame from a client is refused, and refused as an
    // authorization failure rather than as a malformed frame: there is
    // nothing wrong with the bytes, and there is everything wrong with
    // who sent them.
    let (_client, conn, _control) = negotiated_on(
        &f,
        &f.ids[2],
        ALPN_API,
        &mut acceptor,
        PeerRole::Client,
        Lane::Unary,
        &[],
    )
    .await;
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(
        &encode_frame(
            KIND_COLLECTOR_SUBMIT,
            COLLECTOR_SUBMIT_VERSION,
            &[0x02, 0xaa, 0xbb],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    send.finish().unwrap();
    loop {
        match event(&mut acceptor).await {
            TransportEvent::ApiRequest { .. } => {
                panic!("a client opened a submission stream")
            }
            TransportEvent::Closed { reason, .. } => {
                assert!(
                    matches!(reason, CloseReason::Rejected(ref m) if m.contains("submit")),
                    "{reason:?}"
                );
                break;
            }
            _ => {}
        }
    }

    // And the exception is enumerated at one version, like the binding's.
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut acceptor,
        PeerRole::Frontend,
        &[],
    )
    .await;
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(
        &encode_frame(
            KIND_COLLECTOR_SUBMIT,
            // Past every version this build reads: 1, 2 for a command
            // answered on the release alone (task-d100), and 3 for one
            // relayed to the leader alone (task-d102).
            COLLECTOR_SUBMIT_RELAYED_VERSION + 1,
            &[0x02, 0xaa, 0xbb],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    send.finish().unwrap();
    loop {
        match event(&mut acceptor).await {
            TransportEvent::ApiRequest { .. } => panic!("another submission version was admitted"),
            TransportEvent::Closed { reason, .. } => {
                assert!(matches!(reason, CloseReason::Malformed(_)), "{reason:?}");
                break;
            }
            _ => {}
        }
    }
}

/// A caller asks a question on a stream it opens and reads the answer on
/// the same stream.
///
/// The client shape, and the only one that reads a node's reply.
/// `Transport::send` is the other shape -- output addressed *to* a node,
/// on a stream whose receiving half nobody reads -- and this is beside
/// it, not in place of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_caller_asks_a_question_and_reads_the_answer_on_the_same_stream() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"who am i").unwrap();
    let answered = tokio::join!(
        caller.request(connection, question, Duration::from_secs(5)),
        async {
            loop {
                if let TransportEvent::ApiRequest {
                    frame, responder, ..
                } = event(&mut node).await
                {
                    assert_eq!(frame.kind, KIND_SESSION_BIND);
                    assert_eq!(frame.payload, b"who am i");
                    responder
                        .respond(
                            encode_frame(KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION, b"you are")
                                .unwrap(),
                        )
                        .await
                        .unwrap();
                    return;
                }
            }
        }
    )
    .0;

    let answer = answered.expect("the caller read its answer");
    assert_eq!(answer.kind, KIND_SESSION_BIND_ACK);
    assert_eq!(answer.payload, b"you are");
    // A caller's datagrams are the api plane's, counted apart from the
    // peer plane's (task-d70), and read the same way apart from the
    // transport.
    let traffic = node.traffic_reader().read();
    assert!(
        traffic.api.datagrams_sent > 0 && traffic.api.datagrams_received > 0,
        "{traffic:?}"
    );
    assert_eq!(
        (traffic.datagrams_sent, traffic.datagrams_received),
        (0, 0),
        "no peer connection"
    );
}

/// A subscription reads what its node pushes, frame by frame, until the
/// node ends the stream; a wait that finds nothing loses nothing; and a
/// subscriber that goes away is one the node's next writes fail for.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_reads_each_frame_its_node_pushes_until_the_end() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;
    let open = |text: &[u8]| encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, text).unwrap();
    let push = |text: &[u8]| encode_frame(KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION, text);
    let wait = Duration::from_secs(5);

    let mut subscription = caller
        .subscribe(connection, open(b"follow"), wait)
        .await
        .expect("the question was written");
    let asked = |node: Transport| async {
        let mut node = node;
        loop {
            if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                return (node, responder);
            }
        }
    };
    let (node, mut responder) = asked(node).await;
    assert!(matches!(
        subscription.next(Duration::from_millis(50)).await,
        Err(RequestError::Timeout)
    ));
    for text in [&b"one"[..], b"two", b""] {
        responder.push(&push(text).unwrap()).await.unwrap();
    }
    for text in [&b"one"[..], b"two", b""] {
        let frame = subscription.next(wait).await.unwrap().expect("a frame");
        assert_eq!(frame.payload, text);
    }
    responder.finish().unwrap();
    assert!(subscription.next(wait).await.unwrap().is_none());

    // One the subscriber drops: the node's pushes fail before long.
    let subscription = caller
        .subscribe(connection, open(b"follow"), wait)
        .await
        .expect("the question was written");
    let (_node, mut responder) = asked(node).await;
    drop(subscription);
    tokio::time::timeout(wait, async {
        while responder.push(&push(b"more").unwrap()).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the node writes on to nobody");
}

/// A subscriber that doesn't come for its frames holds back neither the
/// other answers on its connection (task-d171) nor, in the end, itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_that_is_behind_holds_no_other_answer_back() {
    const FRAMES: usize = 5;
    const LEN: usize = 900 * 1024;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let mut caller = limits();
    caller.lanes[Lane::Unary.index()].receive_window = 256 * 1024;
    let caller = bind_with(&f, 1, caller);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;
    let open = |text: &[u8]| encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, text).unwrap();
    let answer =
        |len| encode_frame(KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION, &vec![1u8; len]).unwrap();
    let wait = Duration::from_secs(5);

    let mut subscription = caller
        .subscribe(connection, open(b"follow"), wait)
        .await
        .expect("the question was written");
    let TransportEvent::ApiRequest { mut responder, .. } = event(&mut node).await else {
        panic!("not the subscription");
    };
    let frame = answer(LEN);
    let pushes = tokio::spawn(async move {
        for _ in 0..FRAMES {
            responder.push(&frame).await.unwrap();
        }
        responder.finish().unwrap();
    });
    tokio::time::sleep(Duration::from_millis(500)).await;

    let started = std::time::Instant::now();
    let (answered, ()) = tokio::join!(caller.request(connection, open(b"q"), wait), async {
        let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await else {
            panic!("not the question");
        };
        responder.respond(answer(200 * 1024)).await.unwrap();
    });
    assert_eq!(answered.unwrap().payload.len(), 200 * 1024);
    let waited = started.elapsed();
    assert!(
        waited < Duration::from_secs(2),
        "the answer waited {waited:?}"
    );
    for _ in 0..FRAMES {
        let frame = subscription.next(wait).await.unwrap().expect("a frame");
        assert_eq!(frame.payload.len(), LEN);
    }
    assert!(subscription.next(wait).await.unwrap().is_none());
    pushes.await.unwrap();
}

/// An answer above its kind's class limit is refused as a bound, not
/// truncated.
///
/// The caller reads through the same bounded reader as everything else,
/// so the limit is checked from the length header before a payload is
/// allocated. A caller that truncated instead would hand a short frame
/// to a decoder and call whatever came out an answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_above_its_class_limit_is_refused_as_a_bound() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;

    // A negotiation-range kind, whose class limit is 64 KiB, carrying
    // far more. Built by hand: the encoder refuses it too, which is the
    // point -- nothing well-behaved produces this, and the reader must
    // not accept it if something does.
    let payload = vec![0u8; 100_000];
    let mut oversize = Vec::with_capacity(payload.len() + HEADER_LEN);
    oversize.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    oversize.extend_from_slice(&0x0003u16.to_be_bytes());
    oversize.extend_from_slice(&1u16.to_be_bytes());
    oversize.extend_from_slice(&payload);

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"ask").unwrap();
    let answered = tokio::join!(
        caller.request(connection, question, Duration::from_secs(5)),
        async {
            loop {
                if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                    let _ = responder.respond(oversize.clone()).await;
                    return;
                }
            }
        }
    )
    .0;

    assert!(
        matches!(answered, Err(RequestError::Malformed(_))),
        "{answered:?}"
    );
}

/// A connection that the far end closes instead of answering fails the
/// request with the reason it closed with: a session whose credential is
/// refused and one that this node cannot check yet both end so, and the
/// caller does something else for each.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_whose_connection_is_closed_on_it_says_why() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"ask").unwrap();
    let answered = tokio::join!(
        caller.request(connection, question, Duration::from_secs(5)),
        async {
            loop {
                if let TransportEvent::ApiRequest { connection, .. } = event(&mut node).await {
                    node.disconnect(connection, CloseCode::Rejected, BIND_REFUSED);
                    return;
                }
            }
        }
    )
    .0;

    assert!(
        matches!(&answered, Err(RequestError::Stream(why)) if why.contains(BIND_REFUSED)),
        "{answered:?}"
    );
}

/// No answer within the deadline is an unknown outcome, not a failure.
///
/// The error says only that this caller did not hear back here. What the
/// node did with the question is not settled by it, which is why the
/// invocation keeps its identity and is resolvable by it.
#[tokio::test(flavor = "multi_thread")]
async fn no_answer_within_the_deadline_is_unknown_rather_than_failed() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"ask").unwrap();
    let answered = tokio::join!(
        caller.request(connection, question, Duration::from_millis(300)),
        async {
            // The node takes the question and says nothing. The
            // responder is held rather than dropped, so this is a slow
            // answer and not a closed stream.
            loop {
                if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    drop(responder);
                    return;
                }
            }
        }
    )
    .0;

    assert_eq!(answered, Err(RequestError::Timeout));
}

/// A request's deadline bounds the whole request, including the wait for
/// admission behind other traffic.
///
/// A caller that asked to wait 300ms must not wait behind an earlier
/// request's open slot for as long as that request takes, and then be
/// given 300ms again for each phase after it. Caught before admission,
/// the request was never written, so it is refused as a send that timed
/// out rather than reported as an unknown outcome.
#[tokio::test(flavor = "multi_thread")]
async fn a_deadline_bounds_the_wait_for_admission_as_well() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let mut one_open = limits();
    one_open.budget.max_opens = 1;
    let caller = bind_with(&f, 1, one_open);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"ask").unwrap();
    let (held, (waited, elapsed), ()) = tokio::join!(
        // The first request takes the only open slot and is answered by
        // nobody for a while.
        caller.request(connection, question.clone(), Duration::from_secs(4)),
        async {
            // Asked once the first holds the slot.
            tokio::time::sleep(Duration::from_millis(200)).await;
            let started = std::time::Instant::now();
            let answer = caller
                .request(connection, question.clone(), Duration::from_millis(300))
                .await;
            (answer, started.elapsed())
        },
        async {
            loop {
                if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    drop(responder);
                    return;
                }
            }
        }
    );
    let _ = held;
    assert_eq!(waited, Err(RequestError::Send(SendError::Timeout)));
    assert!(
        elapsed < Duration::from_millis(1500),
        "a 300ms request waited {elapsed:?} for admission"
    );
}

/// A question may only be asked on a connection this side dialed, on the
/// caller's plane.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_is_only_asked_on_a_connection_this_side_dialed() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let caller = bind(&f, 1);
    let dialled = asked_on(&f, &caller, &node).await;
    let accepted = match event(&mut node).await {
        TransportEvent::Connected { connection, .. } => connection,
        other => panic!("{other:?}"),
    };

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"ask").unwrap();
    assert_eq!(
        node.request(accepted, question.clone(), Duration::from_millis(200))
            .await,
        Err(RequestError::NotAQuestionToAsk),
        "a node answered questions; it does not ask them on a connection it accepted"
    );
    assert_eq!(
        caller
            .request(
                coord_transport::ConnectionId(dialled.0 + 1000),
                question,
                Duration::from_millis(200)
            )
            .await,
        Err(RequestError::NotConnected)
    );
}

/// A caller's connection to a node, on the unary lane.
async fn asked_on(
    f: &Fixture,
    caller: &Transport,
    node: &Transport,
) -> coord_transport::ConnectionId {
    caller
        .connect(
            node.local_addr().unwrap(),
            &f.ids[0].name,
            PeerRole::Client,
            None,
            Lane::Unary,
            f.ids[0].expected(),
        )
        .await
        .expect("the caller connected")
}

/// Take the caller's own `Connected` event, so what follows is the
/// exchange and not the handshake.
async fn drained(node: &mut Transport) {
    match event(node).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
}

/// Both ends of a peer pair may dial, and the pair still holds a link.
///
/// A lane holds one connection, so when two arrive one has to go -- and
/// both ends have to close the *same* one. If each end decided locally
/// ("the newer wins") each would close the connection the other kept
/// and the pair would go dead while both sides believed they were
/// connected. The committed identities decide instead, so the answer is
/// the same at both ends.
#[tokio::test(flavor = "multi_thread")]
async fn both_ends_may_dial_and_the_pair_still_holds_one_link() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);

    // Each dials the other on the same lane, so each link is offered two
    // connections. The dial that loses the collision is closed, so its
    // caller may well see an error -- that is not a failure to reach the
    // peer, and what follows is the check that it was not.
    let dial = async |from: &Transport, to: &Transport, to_id: &TestIdentity| {
        let addr = to.local_addr().unwrap();
        let _ = from
            .connect(
                addr,
                &to_id.name,
                PeerRole::Voter,
                Some(inc(1)),
                Lane::Control,
                to_id.expected(),
            )
            .await;
    };
    //
    // At the same time, which is the case that matters: each end
    // registers its own dial before the other's arrives, so each has an
    // incumbent to choose against. Dialled one after the other there is
    // never a choice to get wrong.
    tokio::join!(dial(&a, &b, &f.ids[1]), dial(&b, &a, &f.ids[0]));

    // Let both ends see every connection settle, including the one that
    // loses its slot.
    for _ in 0..3 {
        let _ = timeout(Duration::from_millis(500), a.next_event()).await;
        let _ = timeout(Duration::from_millis(500), b.next_event()).await;
    }

    assert!(
        a.linked(r(1), inc(1), Lane::Control),
        "the pair closed both of its connections at this end"
    );
    assert!(
        b.linked(r(0), inc(1), Lane::Control),
        "the pair closed both of its connections at the other end"
    );

    // And the surviving connection carries traffic each way, which is
    // the only thing the link was for.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"a").unwrap(),
    )
    .unwrap();
    b.send(
        dest(0, Lane::Control),
        DOMAIN,
        evidence_frame(b"b").unwrap(),
    )
    .unwrap();
    for (side, want) in [(&mut b, b"a"), (&mut a, b"b")] {
        loop {
            match event(side).await {
                TransportEvent::PeerFrame { payload, .. } => {
                    assert_eq!(payload, want);
                    break;
                }
                TransportEvent::Closed { reason, .. } => {
                    assert!(matches!(reason, CloseReason::Replaced), "{reason:?}");
                }
                _ => {}
            }
        }
    }
}

/// The same, over and over on a busy machine: whatever order the tasks of an
/// endpoint run in, the connection that stays is the one each end sends on.
///
/// The end whose dial loses takes the other's connection in and puts its own
/// away at the same time. A link that was looked up by the one and then
/// forgotten as idle by the other held a connection that was read and that
/// nothing could send on, while the far end kept it and refused every redial.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_link_taken_while_the_losing_dial_leaves_it_is_sent_on() {
    let rounds: usize = std::env::var("DIAL_ROUNDS")
        .map_or(Ok(20), |n| n.parse())
        .unwrap();
    let f = Arc::new(fixture(&[PeerRole::Voter, PeerRole::Voter]));
    let mut pairs = tokio::task::JoinSet::new();
    for pair in 0..16 {
        let f = f.clone();
        pairs.spawn(async move {
            for round in 0..rounds {
                let (mut a, mut b) = (bind(&f, 0), bind(&f, 1));
                let dial = async |from: &Transport, to: &Transport, to_id: &TestIdentity| {
                    let addr = to.local_addr().unwrap();
                    let (role, lane) = (PeerRole::Voter, Lane::Control);
                    let _ = from
                        .connect(
                            addr,
                            &to_id.name,
                            role,
                            Some(inc(1)),
                            lane,
                            to_id.expected(),
                        )
                        .await;
                };
                tokio::join!(dial(&a, &b, &f.ids[1]), dial(&b, &a, &f.ids[0]));
                let until = tokio::time::Instant::now() + Duration::from_secs(2);
                let linked = |a: &Transport, b: &Transport| {
                    (
                        a.linked(r(1), inc(1), Lane::Control),
                        b.linked(r(0), inc(1), Lane::Control),
                    )
                };
                // Both, and still so once the losing dial has gone.
                let mut steady = 0;
                while steady < 10 && tokio::time::Instant::now() < until {
                    let quiet = Duration::from_millis(5);
                    let _ = timeout(quiet, a.next_event()).await;
                    let _ = timeout(quiet, b.next_event()).await;
                    steady = match linked(&a, &b) {
                        (true, true) => steady + 1,
                        _ => 0,
                    };
                }
                assert_eq!(linked(&a, &b), (true, true), "pair {pair}, round {round}");
                // Their sockets go with them.
                let soon = Duration::from_millis(200);
                tokio::join!(a.shutdown(soon), b.shutdown(soon));
            }
        });
    }
    while let Some(pair) = pairs.join_next().await {
        pair.unwrap();
    }
}

/// A listener that serves one plane offers that plane's ALPN and no
/// other.
///
/// The two planes' events are read in different places, so a frame that
/// arrived on the wrong listener is not merely misrouted: it is never
/// served at all, and the caller waits for an answer nobody is going to
/// give. Keeping a listener's ALPN to its own plane is what makes an
/// address a hint -- a dialler that guessed the wrong one of a node's
/// two addresses fails to negotiate and tries the next.
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_of_one_plane_refuses_the_other_planes_alpn() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut local = f.ids[0].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]);
    local.serves = Some(Class::Peer);
    let acceptor = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        local,
        f.binder.clone(),
        limits(),
    )
    .unwrap();

    let client = raw_client(&f, &f.ids[1], ALPN_API);
    let refused = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await;

    assert!(
        refused.is_err(),
        "a peer listener negotiated an api-plane connection"
    );

    // The plane it does serve still negotiates, so this is a refusal of
    // the ALPN and not of the endpoint.
    let peer = raw_client(&f, &f.ids[0], ALPN_PEER);
    assert!(
        peer.connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
            .unwrap()
            .await
            .is_ok()
    );
}

/// A voter that dials the api listener of a peer is told that the
/// address serves the other plane, not a connection failure (task-d16).
///
/// A catalog lists both of a node's addresses without saying which is
/// which, so a peer dial meets the api listener at every node whose api
/// address comes first. Reported as a failure to connect, that refusal
/// was the only error a dial kept whenever it was tried last, and it hid
/// why the peer address had failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_dial_to_the_other_planes_listener_is_told_it_is_the_wrong_plane() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut local = f.ids[0].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]);
    local.serves = Some(Class::Api);
    let api = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        local,
        f.binder.clone(),
        limits(),
    )
    .unwrap();
    let dialer = bind(&f, 1);

    let refused = dialer
        .connect(
            api.local_addr().unwrap(),
            &f.ids[0].name,
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            f.ids[0].expected(),
        )
        .await;

    assert!(
        matches!(refused, Err(TransportError::WrongPlane)),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_session_binding_is_the_only_undecodable_kind_an_api_stream_may_carry() {
    // The binding frame's payload belongs to `coord-session`, so this
    // crate admits it by kind. That exception is enumerated: it covers
    // exactly this kind at exactly this version, and no other kind the
    // typed decoder does not know reaches a consumer.
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut acceptor,
        PeerRole::Frontend,
        &[],
    )
    .await;

    // The binding arrives as a request frame, undecoded.
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(
        &encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, &[0x02, 0xaa, 0xbb]).unwrap(),
    )
    .await
    .unwrap();
    send.finish().unwrap();
    loop {
        match event(&mut acceptor).await {
            TransportEvent::ApiRequest { frame, .. } => {
                assert_eq!(frame.kind, KIND_SESSION_BIND);
                assert_eq!(frame.version, SESSION_BIND_VERSION);
                break;
            }
            TransportEvent::Closed { reason, .. } => panic!("binding refused: {reason:?}"),
            _ => {}
        }
    }

    // A binding of another version, the acknowledgement kind (which only
    // the frontend may send), and a neighbouring unregistered kind are
    // each refused. A refusal closes the connection, so each case gets
    // its own.
    for (kind, version) in [
        (KIND_SESSION_BIND, SESSION_BIND_VERSION + 1),
        (KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION),
        (KIND_SESSION_BIND + 0x10, SESSION_BIND_VERSION),
    ] {
        let (_client, conn, _control) = negotiated(
            &f,
            &f.ids[1],
            ALPN_API,
            &mut acceptor,
            PeerRole::Frontend,
            &[],
        )
        .await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(&encode_frame(kind, version, &[0x02, 0xaa, 0xbb]).unwrap())
            .await
            .unwrap();
        send.finish().unwrap();
        loop {
            match event(&mut acceptor).await {
                TransportEvent::ApiRequest { .. } => {
                    panic!("{kind:#06x} v{version} was dispatched as a request")
                }
                TransportEvent::Closed { reason, .. } => {
                    assert!(
                        matches!(reason, CloseReason::Malformed(_)),
                        "{kind:#06x} v{version}: {reason:?}"
                    );
                    break;
                }
                _ => {}
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_pipelined_behind_the_hello_is_not_lost() {
    // One QUIC read can carry the hello and the close that follows it.
    // The reader holding those extra bytes lives with the control stream,
    // so the close is honored rather than discarded with a per-read
    // reader.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let close = MessageV1::Close(CloseV1 {
        code: 0x1234,
        reason: coord_types::wire_v1::BoundedBytes::new(b"bye".to_vec()).unwrap(),
    })
    .encode()
    .unwrap();
    let (_client, _conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_PEER,
        &mut acceptor,
        PeerRole::Voter,
        &close,
    )
    .await;
    match event(&mut acceptor).await {
        TransportEvent::Closed { reason, .. } => {
            assert_eq!(reason, CloseReason::PeerClosed { code: 0x1234 })
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_frame_deadline_bounds_the_whole_peer_send() {
    // A peer that grants no more flow-control credit lets the stream open
    // complete and then leaves the write pending. The deadline covers the
    // complete frame, so the sender gives up instead of hanging.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let mut transport = quinn::TransportConfig::default();
    transport.receive_window(quinn::VarInt::from_u32(4096));
    transport.stream_receive_window(quinn::VarInt::from_u32(4096));
    let client = raw_client_with(&f, &f.ids[1], ALPN_PEER, Arc::new(transport));
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&hello(PeerRole::Voter, CLUSTER, Some(inc(1))))
        .await
        .unwrap();
    match event(&mut acceptor).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
    // Far more than the peer's window, and it never reads a byte. The
    // queue accepts it; the lane's sender opens the stream and then
    // waits on credit that never comes.
    let big = evidence_frame(&vec![7u8; 256 * 1024]).unwrap();
    acceptor
        .send(
            coord_transport::Destination::Replica {
                replica: r(1),
                incarnation: inc(1),
                lane: Lane::Control,
            },
            DOMAIN,
            big,
        )
        .expect("queued");
    // With one deadline over the whole frame the sender gives up and
    // counts the loss; without it the write stays pending forever and
    // this lane never sends again.
    let started = std::time::Instant::now();
    loop {
        let stats = acceptor
            .stats(r(1), inc(1), Lane::Control)
            .expect("the lane exists");
        if stats.refused > 0 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the sender never gave up: {stats:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_connection_on_one_lane_replaces_and_closes_the_first() {
    // One connection per lane. A second dial of the same lane by the same
    // replica takes the slot; leaving the displaced connection open would
    // keep its receive loop, streams and windows alive, so repeated dials
    // would multiply exactly the capacity the lane bounds.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    connect_lane(&b, &a, &f.ids[0], Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));
    assert_eq!(a.connections(), 1);
    connect_lane(&b, &a, &f.ids[0], Lane::Control).await;
    // The acceptor sees the new connection and the old one ending; the
    // order of the two is not fixed.
    let mut seen = (false, false);
    while !(seen.0 && seen.1) {
        match event(&mut a).await {
            TransportEvent::Connected { .. } => seen.0 = true,
            TransportEvent::Closed { .. } => seen.1 = true,
            other => panic!("{other:?}"),
        }
    }
    // Settle: exactly one connection for the lane, not two.
    for _ in 0..50 {
        if a.connections() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(a.connections(), 1, "the displaced connection is closed");
}

/// Binds each registered leaf to the identity it was issued for, and
/// checks nothing else: in particular not the rule that refuses a
/// non-voter certificate naming a voter's replica. With it the transport's
/// own keying of links is tested by itself, as it must hold for a
/// connection bound before its node's role changed.
struct BindsAnyRole(std::collections::HashMap<Vec<u8>, (ReplicaId, ReplicaIncarnation, PeerRole)>);

impl coord_transport::IdentityBinder for BindsAnyRole {
    fn bind(
        &self,
        certs: &[rustls_pki_types::CertificateDer<'_>],
        hello: &HelloV1,
    ) -> Result<coord_transport::BoundIdentity, coord_transport::BindError> {
        let leaf = certs
            .first()
            .ok_or(coord_transport::BindError::NoCertificate)?;
        let (replica, incarnation, role) = self
            .0
            .get(leaf.as_ref())
            .ok_or(coord_transport::BindError::UnknownCertificate)?;
        if hello.role != *role {
            return Err(coord_transport::BindError::RoleNotAuthorized);
        }
        Ok(coord_transport::BoundIdentity {
            role: *role,
            replica: Some(*replica),
            incarnation: Some(*incarnation),
            collector_of: None,
            capabilities: hello.capabilities.as_slice().to_vec(),
        })
    }
}

/// A connection bound as an observer naming voter 1's replica keeps a
/// link of its own (design Section 10.1). The replica's link is the one
/// frames to voter 1 go out on, and a newcomer from the same identity
/// takes its lane slot; keyed by replica alone, the observer's dial would
/// close voter 1's connection as replaced and receive what is sent to
/// voter 1. Keyed by role too, voter 1 keeps its connection and its
/// frames, and the observer gets none of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_voter_naming_a_voters_replica_does_not_take_its_link() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let posing =
        f.ca.issue("node-1-observer", r(1), inc(1), PeerRole::Observer);
    let binder: Arc<dyn coord_transport::IdentityBinder> = Arc::new(BindsAnyRole(
        f.ids
            .iter()
            .chain([&posing])
            .map(|id| {
                (
                    id.chain[0].as_ref().to_vec(),
                    (id.replica, id.incarnation, id.role),
                )
            })
            .collect(),
    ));
    let at = |id: &TestIdentity| {
        Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            id.local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]),
            binder.clone(),
            limits(),
        )
        .unwrap()
    };
    let mut a = at(&f.ids[0]);
    let mut b = at(&f.ids[1]);
    let mut observer = at(&posing);

    connect_lane(&b, &a, &f.ids[0], Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));

    observer
        .connect(
            a.local_addr().unwrap(),
            &f.ids[0].name,
            PeerRole::Observer,
            Some(inc(1)),
            Lane::Control,
            f.ids[0].expected(),
        )
        .await
        .unwrap();
    match event(&mut a).await {
        TransportEvent::Connected { identity, .. } => {
            assert_eq!(identity.role, PeerRole::Observer);
            assert_eq!(identity.replica, Some(r(1)));
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        event(&mut observer).await,
        TransportEvent::Connected { .. }
    ));
    // Voter 1's connection is not closed as replaced: no event at all
    // follows at `a`, and both connections stay.
    assert!(
        timeout(Duration::from_millis(500), a.next_event())
            .await
            .is_err(),
        "voter 1's link moved"
    );
    assert_eq!(a.connections(), 2);

    // The transport reports the role it bound, not the replica's: what
    // the observer sends reaches `a` as an observer's, under voter 1's
    // replica, and nothing downstream takes it for voter 1's.
    observer
        .send(
            dest(0, Lane::Control),
            DOMAIN,
            evidence_frame(b"from-the-observer").unwrap(),
        )
        .unwrap();
    match event(&mut a).await {
        TransportEvent::PeerFrame {
            provenance,
            payload,
            ..
        } => {
            assert_eq!(payload, b"from-the-observer");
            assert_eq!(provenance.from(), r(1));
            assert_eq!(provenance.role(), PeerRole::Observer);
            assert!(!provenance.is_voter());
        }
        other => panic!("{other:?}"),
    }

    // What is sent to voter 1 reaches voter 1, and never the observer.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"to-voter-1").unwrap(),
    )
    .unwrap();
    match event(&mut b).await {
        TransportEvent::PeerFrame { payload, .. } => assert_eq!(payload, b"to-voter-1"),
        other => panic!("{other:?}"),
    }
    assert!(
        timeout(Duration::from_millis(300), observer.next_event())
            .await
            .is_err(),
        "the observer received voter 1's frame"
    );
}

/// A binder that refuses every certificate with one reason.
struct Refuses(coord_transport::BindError);

impl coord_transport::IdentityBinder for Refuses {
    fn bind(
        &self,
        _: &[rustls_pki_types::CertificateDer<'_>],
        _: &HelloV1,
    ) -> Result<coord_transport::BoundIdentity, coord_transport::BindError> {
        Err(self.0.clone())
    }
}

/// A handshake refused because an observer's or learner's certificate
/// names a committed voter is counted on the node that refused it, and
/// no other refusal is (design Section 20.4). The peer learns only that
/// it was refused; what the count says -- an issuer signed what it never
/// should -- is for this node's operator.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_voter_naming_a_voter_is_counted_where_it_is_refused() {
    use coord_transport::BindError;
    let f = fixture(&[PeerRole::Voter]);
    let posing =
        f.ca.issue("node-1-observer", r(1), inc(1), PeerRole::Observer);
    // The dialer accepts the voter it dials; only the acceptor refuses.
    let dialer: Arc<dyn coord_transport::IdentityBinder> = Arc::new(BindsAnyRole(
        f.ids
            .iter()
            .map(|id| {
                (
                    id.chain[0].as_ref().to_vec(),
                    (id.replica, id.incarnation, id.role),
                )
            })
            .collect(),
    ));
    for (reason, counted) in [
        (BindError::NonVoterNamesVoter, 1),
        (BindError::RoleNotAuthorized, 0),
        (BindError::IncarnationMismatch, 0),
    ] {
        let accepting = Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            f.ids[0].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]),
            Arc::new(Refuses(reason.clone())),
            limits(),
        )
        .unwrap();
        let observer = Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            posing.local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]),
            dialer.clone(),
            limits(),
        )
        .unwrap();
        let refused = observer
            .connect(
                accepting.local_addr().unwrap(),
                &f.ids[0].name,
                PeerRole::Observer,
                Some(inc(1)),
                Lane::Control,
                f.ids[0].expected(),
            )
            .await;
        assert!(refused.is_err(), "{reason:?}: the handshake completed");
        assert_eq!(
            accepting.peer_traffic().refused_voter_names,
            counted,
            "{reason:?}"
        );
        assert_eq!(observer.peer_traffic().refused_voter_names, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_link_is_not_kept_for_the_process_lifetime() {
    // Every API connection and every replica incarnation is its own link
    // key. Keeping an emptied link would retain its queues, semaphores
    // and counters for as long as the endpoint lives, so ordinary
    // connect/disconnect churn would grow without bound.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind(&f, 0);
    assert_eq!(a.links(), 0);
    for _ in 0..4 {
        let b = bind(&f, 1);
        connect_lane(&b, &a, &f.ids[0], Lane::Control).await;
        assert!(matches!(
            event(&mut a).await,
            TransportEvent::Connected { .. }
        ));
        assert_eq!(a.links(), 1);
        b.shutdown(Duration::from_secs(2)).await;
        match event(&mut a).await {
            TransportEvent::Closed { .. } => {}
            other => panic!("{other:?}"),
        }
        for _ in 0..50 {
            if a.links() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(a.links(), 0, "the emptied link is released");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reply_is_admitted_under_the_same_budgets_as_any_other_traffic() {
    // A reply is traffic. Writing it straight to the stream would let
    // concurrent unary requests, or many API connections, hand window
    // after window to QUIC outside the node and destination caps the
    // lanes exist to enforce.
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    assert_eq!(acceptor.node_budget(), (0, 0));
    let client = raw_client(&f, &f.ids[1], ALPN_API);
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut control, _control_recv) = conn.open_bi().await.unwrap();
    control
        .write_all(&hello_with(
            PeerRole::Frontend,
            CLUSTER,
            None,
            vec![Lane::Unary.capability()],
        ))
        .await
        .unwrap();
    match event(&mut acceptor).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    send.write_all(&request_frame()).await.unwrap();
    send.finish().unwrap();
    let responder = match event(&mut acceptor).await {
        TransportEvent::ApiRequest { responder, .. } => responder,
        other => panic!("{other:?}"),
    };
    let reply = evidence_frame(&vec![3u8; 64 * 1024]).unwrap();
    let size = reply.len();
    responder.respond(reply).await.unwrap();
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    while let Some(n) = recv.read(&mut buf).await.unwrap() {
        got.extend_from_slice(&buf[..n]);
    }
    assert_eq!(got.len(), size, "the reply arrived whole");
    // The reply passed through the node budget on its way out.
    let (_, peak) = acceptor.node_budget();
    assert!(peak >= size, "the reply was never charged: peak {peak}");
}

/// A minimal well-formed unary request frame.
fn request_frame() -> Vec<u8> {
    let mut request = coord_types::logical_v1::LogicalRequest::new(
        coord_types::ids::NamespaceId([5; 16]),
        coord_types::logical_v1::CanonicalOperation::Put(coord_types::logical_v1::PutOp {
            key: vec![1],
            value: vec![2],
            lease: None,
            prev_kv: false,
        }),
    );
    request.canonicalize();
    let retry_key = coord_types::RetryKey {
        cluster_id: CLUSTER,
        domain_id: DOMAIN,
        session_id: coord_types::ids::SessionId([3; 16]),
        client_instance_id: coord_types::ids::ClientInstanceId([4; 16]),
        request_sequence: coord_types::ids::RequestSequence::new(1).unwrap(),
    };
    MessageV1::Request(coord_types::wire_v1::RequestV1::new(retry_key, &request, 0, 0).unwrap())
        .encode()
        .unwrap()
}

/// Open a raw QUIC connection to `acceptor` offering `alpn`, with a
/// client certificate only when `identity` is given, and send `first` as
/// the first control frame. Returns how the acceptor ended it.
async fn raw_first_frame(
    f: &Fixture,
    acceptor: &mut Transport,
    server: &TestIdentity,
    alpn: &[u8],
    identity: Option<&TestIdentity>,
    first: Vec<u8>,
) -> (Option<CloseReason>, bool) {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(f.ca.roots());
    let mut client = match identity {
        Some(id) => builder
            .with_client_auth_cert(id.chain.clone(), id.key.clone_key())
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    client.alpn_protocols = vec![alpn.to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client).unwrap(),
    )));
    let addr = acceptor.local_addr().unwrap();
    let Ok(conn) = endpoint.connect(addr, &server.name).unwrap().await else {
        // The handshake itself failed: nothing reaches negotiation.
        return (None, false);
    };
    // A rejected certificate surfaces as a connection error here rather
    // than at `connect`, because QUIC carries the alert asynchronously.
    let Ok((mut send, _recv)) = conn.open_bi().await else {
        return (None, false);
    };
    if send.write_all(&first).await.is_err() {
        return (None, false);
    }
    let mut connected = false;
    let reason = loop {
        match event(acceptor).await {
            TransportEvent::Connected { .. } => connected = true,
            TransportEvent::Closed { reason, .. } => break Some(reason),
            _ => {}
        }
        if connected {
            break None;
        }
    };
    conn.close(0u32.into(), b"");
    (reason, connected)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_reaches_the_api_plane_without_a_client_certificate() {
    // Negotiated without one, and announced to the runtime once its first
    // stream carries a bind (task-d122; the gate's own acceptance is in
    // `pre_bind.rs`).
    let f = fixture(&[PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(f.ca.roots())
        .with_no_client_auth();
    client.alpn_protocols = vec![ALPN_API.to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(client).unwrap(),
    )));
    let conn = endpoint
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut control, _control_recv) = conn.open_bi().await.unwrap();
    control
        .write_all(&hello_with(
            PeerRole::Client,
            CLUSTER,
            None,
            vec![Lane::Unary.capability()],
        ))
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    send.write_all(&encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"token").unwrap())
        .await
        .unwrap();
    send.finish().unwrap();
    match event(&mut acceptor).await {
        TransportEvent::Connected { identity, .. } => {
            assert_eq!(identity.role, PeerRole::Client);
            assert_eq!(identity.replica, None);
        }
        other => panic!("anonymous client not connected: {other:?}"),
    }
    assert!(matches!(
        event(&mut acceptor).await,
        TransportEvent::ApiRequest { .. }
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_api_role_that_acts_for_others_is_refused_without_a_client_certificate() {
    let f = fixture(&[PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    for role in [PeerRole::Frontend, PeerRole::KineCollector] {
        let (reason, connected) = raw_first_frame(
            &f,
            &mut acceptor,
            &f.ids[0],
            ALPN_API,
            None,
            hello_with(role, CLUSTER, None, vec![Lane::Unary.capability()]),
        )
        .await;
        assert!(!connected, "{role:?} negotiated anonymously");
        assert!(
            matches!(reason, Some(CloseReason::Rejected(_))),
            "{role:?}: {reason:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_peer_plane_still_requires_a_client_certificate() {
    let f = fixture(&[PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let (reason, connected) = raw_first_frame(
        &f,
        &mut acceptor,
        &f.ids[0],
        ALPN_PEER,
        None,
        hello(PeerRole::Voter, CLUSTER, Some(inc(1))),
    )
    .await;
    assert!(!connected, "a voter negotiated without a certificate");
    assert!(
        reason.is_none() || matches!(reason, Some(CloseReason::Rejected(_))),
        "{reason:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_certificate_outside_the_trust_anchors_is_refused_on_both_planes() {
    let f = fixture(&[PeerRole::Voter]);
    let other = TestCa::new();
    let stranger = other.issue("stranger", r(9), inc(1), PeerRole::Client);
    let mut acceptor = bind(&f, 0);
    for (alpn, first) in [
        (
            ALPN_API,
            hello_with(
                PeerRole::Client,
                CLUSTER,
                None,
                vec![Lane::Unary.capability()],
            ),
        ),
        (ALPN_PEER, hello(PeerRole::Voter, CLUSTER, Some(inc(1)))),
    ] {
        let (reason, connected) =
            raw_first_frame(&f, &mut acceptor, &f.ids[0], alpn, Some(&stranger), first).await;
        assert!(
            !connected,
            "an untrusted certificate negotiated: {reason:?}"
        );
    }
}

/// A watch is not a request with a long answer: the caller opens one
/// stream and the frontend writes events, progress and finally a close
/// onto it over the life of the subscription. A responder that could only
/// write once and finish could not serve that shape at all.
///
/// Each frame is still admitted under both budgets. What differs from a
/// unary reply is only how long the admitted bytes are held: a
/// subscription outlives any one frame, so holding each frame's budget
/// until the stream ends would let one slow consumer take the lane's
/// whole allowance and never give it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_stream_carries_many_frames_and_ends_when_the_frontend_says_so() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    let client = raw_client(&f, &f.ids[1], ALPN_API);
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut control, _control_recv) = conn.open_bi().await.unwrap();
    control
        .write_all(&hello_with(
            PeerRole::Frontend,
            CLUSTER,
            None,
            vec![Lane::Watch.capability()],
        ))
        .await
        .unwrap();
    match event(&mut acceptor).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    send.write_all(&request_frame()).await.unwrap();
    send.finish().unwrap();
    let mut responder = match event(&mut acceptor).await {
        TransportEvent::ApiRequest { responder, .. } => responder,
        other => panic!("{other:?}"),
    };

    let mut expected = Vec::new();
    for round in 0..4u8 {
        let frame = evidence_frame(&vec![round; 1024]).unwrap();
        expected.extend_from_slice(&frame);
        responder.push(&frame).await.unwrap();
    }
    responder.finish().unwrap();

    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    while let Some(n) = recv.read(&mut buf).await.unwrap() {
        got.extend_from_slice(&buf[..n]);
    }
    assert_eq!(
        got, expected,
        "every frame arrived, in order, and the stream ended"
    );
    // Each pushed frame was charged on its way out, like any other
    // traffic: the peak covers at least one whole frame.
    let (_, peak) = acceptor.node_budget();
    assert!(peak >= 1024, "watch frames were never charged: peak {peak}");
}

/// A watch connection from a client that reads each stream through a
/// 64 KiB window, against an acceptor whose budgets let one destination
/// hold 448 KiB of frames in flight, with `frame_timeout` as each frame's
/// deadline (#312 finding 2).
async fn tight_watch_connection(
    f: &Fixture,
    frame_timeout: Duration,
) -> (
    Transport,
    quinn::Endpoint,
    quinn::Connection,
    quinn::SendStream,
) {
    let acceptor = bind_with(
        f,
        0,
        Limits {
            frame_timeout,
            budget: BudgetLimits {
                destination_bytes: 512 * 1024,
                control_reserve: 64 * 1024,
                ..BudgetLimits::default()
            },
            ..limits()
        },
    );
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(quinn::VarInt::from_u32(64 * 1024));
    let client = raw_client_with(f, &f.ids[1], ALPN_API, Arc::new(transport));
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut control, _control_recv) = conn.open_bi().await.unwrap();
    control
        .write_all(&hello_with(
            PeerRole::Frontend,
            CLUSTER,
            None,
            vec![Lane::Watch.capability()],
        ))
        .await
        .unwrap();
    let mut acceptor = acceptor;
    match event(&mut acceptor).await {
        TransportEvent::Connected { .. } => {}
        other => panic!("{other:?}"),
    }
    (acceptor, client, conn, control)
}

/// A stream the client opens with one request on it, and the acceptor's
/// responder for it.
async fn opened(
    acceptor: &mut Transport,
    conn: &quinn::Connection,
) -> (quinn::RecvStream, coord_transport::Responder) {
    let (mut send, recv) = conn.open_bi().await.unwrap();
    send.write_all(&request_frame()).await.unwrap();
    send.finish().unwrap();
    match event(acceptor).await {
        TransportEvent::ApiRequest { responder, .. } => (recv, responder),
        other => panic!("{other:?}"),
    }
}

/// A frame waiting for room under the budgets waits inside its one
/// deadline, which also covers its write (#312 finding 2).
///
/// One stream's consumer stops reading with a frame it was pushed in
/// flight, holding most of the destination's budget until that frame's
/// deadline. A second push and an answer, each larger than the room left
/// and than the client's window, wait for room. They used to wait for it
/// outside their deadline and start their write's own once admitted, so
/// they ended at about two deadlines; they end at about one.
#[tokio::test(flavor = "multi_thread")]
async fn a_frame_waiting_for_room_ends_within_its_one_deadline() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let deadline = Duration::from_secs(1);
    let (mut acceptor, _client, conn, _control) = tight_watch_connection(&f, deadline).await;
    let (mut held_recv, mut holder) = opened(&mut acceptor, &conn).await;
    let (mut push_recv, mut pushed) = opened(&mut acceptor, &conn).await;
    let (mut answer_recv, answered) = opened(&mut acceptor, &conn).await;

    let held = evidence_frame(&vec![1u8; 400 * 1024]).unwrap();
    let holding = tokio::spawn(async move { holder.push(&held).await });
    // The holder is admitted and writing before the others ask for room.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = tokio::time::Instant::now();
    let push = evidence_frame(&vec![2u8; 200 * 1024]).unwrap();
    let answer = evidence_frame(&vec![3u8; 200 * 1024]).unwrap();
    let (push, answer) = tokio::join!(
        async {
            let out = pushed.push(&push).await;
            (out, started.elapsed())
        },
        async {
            let out = answered.respond(answer).await;
            (out, started.elapsed())
        },
    );
    assert_eq!(push.0, Err(SendError::Timeout), "{push:?}");
    assert_eq!(answer.0, Err(SendError::Timeout), "{answer:?}");
    let bound = deadline + Duration::from_millis(500);
    assert!(push.1 < bound, "the push waited {:?}", push.1);
    assert!(answer.1 < bound, "the answer waited {:?}", answer.1);
    assert_eq!(holding.await.unwrap(), Err(SendError::Timeout));

    // A frame its deadline cut short is reset, not finished (#401
    // review): the holder's frame went out in part, and its consumer
    // reads a failure, not a normal end after a truncated frame. The two
    // that never got room are reset as well.
    let (part, reset) = read_until_end(&mut held_recv).await;
    assert!(reset, "the held frame ended normally after {part} bytes");
    let (_, reset) = read_until_end(&mut push_recv).await;
    assert!(reset, "the push that got no room ended normally");
    let (_, reset) = read_until_end(&mut answer_recv).await;
    assert!(reset, "the answer that got no room ended normally");
}

/// A frame cut short partway through its write is reset, both as an
/// answer and as a watch frame (#401 review).
///
/// The client reads nothing, so each 400 KiB frame stops at the client's
/// 64 KiB window and its deadline passes with the rest unwritten. quinn
/// finishes a send stream dropped without a reset, so the client used to
/// read 64 KiB and a clean end.
#[tokio::test(flavor = "multi_thread")]
async fn a_frame_its_deadline_cut_short_is_reset_not_finished() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let deadline = Duration::from_secs(1);
    let (mut acceptor, _client, conn, _control) = tight_watch_connection(&f, deadline).await;
    let (mut watch_recv, mut watch) = opened(&mut acceptor, &conn).await;
    let (mut answer_recv, answer) = opened(&mut acceptor, &conn).await;

    let frame = evidence_frame(&vec![4u8; 400 * 1024]).unwrap();
    assert_eq!(watch.push(&frame).await, Err(SendError::Timeout));
    drop(watch);
    assert_eq!(answer.respond(frame).await, Err(SendError::Timeout));

    // A reset can discard what the client had not read yet, so only the
    // end is checked.
    for (what, recv) in [("watch", &mut watch_recv), ("answer", &mut answer_recv)] {
        let (part, reset) = read_until_end(recv).await;
        assert!(reset, "the {what} stream ended normally after {part} bytes");
    }
}

/// Read `recv` until it ends: how many bytes came, and whether it ended
/// in a reset rather than a normal end.
async fn read_until_end(recv: &mut quinn::RecvStream) -> (usize, bool) {
    let mut got = 0;
    loop {
        match timeout(Duration::from_secs(5), recv.read_chunk(usize::MAX, true))
            .await
            .expect("the stream ends within 5 s")
        {
            Ok(Some(chunk)) => got += chunk.bytes.len(),
            Ok(None) => return (got, false),
            Err(quinn::ReadError::Reset(_)) => return (got, true),
            Err(other) => panic!("after {got} bytes: {other}"),
        }
    }
}

/// A frame waiting for room stops waiting as soon as its stream is
/// stopped or its connection closes (#312 finding 2): nothing written
/// after either would be read.
#[tokio::test(flavor = "multi_thread")]
async fn a_frame_waiting_for_room_stops_waiting_when_its_stream_or_connection_ends() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let deadline = Duration::from_secs(20);
    let (mut acceptor, _client, conn, _control) = tight_watch_connection(&f, deadline).await;
    let (_held_recv, mut holder) = opened(&mut acceptor, &conn).await;
    let (mut stopped_recv, mut stopped) = opened(&mut acceptor, &conn).await;
    let (_closed_recv, mut closed) = opened(&mut acceptor, &conn).await;

    let held = evidence_frame(&vec![1u8; 400 * 1024]).unwrap();
    let holding = tokio::spawn(async move { holder.push(&held).await });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let frame = evidence_frame(&vec![2u8; 200 * 1024]).unwrap();
    let waiting = {
        let frame = frame.clone();
        tokio::spawn(async move { stopped.push(&frame).await })
    };
    let closing = tokio::spawn(async move { closed.push(&frame).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!waiting.is_finished() && !closing.is_finished());

    // The client stops one waiting stream.
    stopped_recv.stop(quinn::VarInt::from_u32(0)).unwrap();
    let out = timeout(Duration::from_secs(5), waiting)
        .await
        .expect("a stopped stream's push stopped waiting")
        .unwrap();
    assert!(matches!(out, Err(SendError::Stream(_))), "{out:?}");
    assert!(
        !closing.is_finished(),
        "the other stream's push ended with it"
    );

    // And closes the connection under the other, and under the holder.
    conn.close(quinn::VarInt::from_u32(0), b"gone");
    let out = timeout(Duration::from_secs(5), closing)
        .await
        .expect("a closed connection's push stopped waiting")
        .unwrap();
    assert!(out.is_err(), "{out:?}");
    let out = timeout(Duration::from_secs(5), holding)
        .await
        .expect("a closed connection's write ended")
        .unwrap();
    assert!(out.is_err(), "{out:?}");
}

/// A connection the runtime above refuses stops being served.
///
/// The transport refuses what it can judge alone -- framing, negotiation,
/// lane -- but whether a bound session may still send is not one of those
/// things. Without this the daemon could only ignore such a caller's
/// frames, which is not the same as closing: the same frame can be sent
/// again on the next stream.
#[tokio::test(flavor = "multi_thread")]
async fn the_runtime_can_close_a_connection_the_transport_would_have_allowed() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Frontend]);
    let mut acceptor = bind(&f, 0);
    let client = raw_client(&f, &f.ids[1], ALPN_API);
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut control, _control_recv) = conn.open_bi().await.unwrap();
    control
        .write_all(&hello_with(
            PeerRole::Frontend,
            CLUSTER,
            None,
            vec![Lane::Unary.capability()],
        ))
        .await
        .unwrap();
    let connection = match event(&mut acceptor).await {
        TransportEvent::Connected { connection, .. } => connection,
        other => panic!("{other:?}"),
    };

    assert!(acceptor.disconnect(connection, CloseCode::Rejected, "not bound"));
    // The close this endpoint took is distinguishable afterwards from one
    // the peer took: it carries this side's own reason.
    match event(&mut acceptor).await {
        TransportEvent::Closed { reason, .. } => {
            assert_eq!(reason, CloseReason::Rejected("not bound".into()));
        }
        other => panic!("{other:?}"),
    }
    // And the peer really is gone, not merely unsubscribed: the client
    // itself observes the close, carrying the code this side sent.
    //
    // This waits for the close rather than probing with `open_bi`.
    // Opening a stream is a local act -- QUIC hands out a stream id
    // without a round trip -- so it can still succeed for as long as the
    // CONNECTION_CLOSE is in flight, which made that check fail about
    // one run in three.
    let ended = timeout(Duration::from_secs(5), conn.closed())
        .await
        .expect("the client observed the close within the bound");
    assert!(
        matches!(
            ended,
            quinn::ConnectionError::ApplicationClosed(ref c)
                if c.error_code == quinn::VarInt::from_u32(CloseCode::Rejected as u32)
        ),
        "the client saw a different ending: {ended:?}"
    );
    for _ in 0..50 {
        if acceptor.connections() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(acceptor.connections(), 0);

    // A connection that is not open is reported as such rather than
    // silently succeeding: the caller learns its close did nothing.
    assert!(!acceptor.disconnect(connection, CloseCode::Rejected, "again"));
}

/// An endpoint that grants several lanes still opens exactly one.
///
/// A node's endpoint grants the lanes its role may use -- a voter grants
/// control and bulk, a collector grants three -- and a `Hello` declares
/// the lane *being opened*. Announcing the endpoint's whole set would
/// declare several lanes on one connection, which the acceptor refuses
/// outright: a peer that saw two would have no way to tell which stream
/// is which.
///
/// The transport's own tests granted capabilities that are not lanes, so
/// nothing here dialled with more than one until a daemon did.
#[tokio::test(flavor = "multi_thread")]
async fn an_endpoint_granting_several_lanes_declares_only_the_one_it_opens() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let granted: Vec<u16> = coord_transport::role_lanes(PeerRole::Voter)
        .iter()
        .map(|lane| lane.capability())
        .collect();
    assert!(granted.len() > 1, "a voter grants more than one lane");

    let a = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        f.ids[0].local(&f.ca, CLUSTER, DOMAIN, granted.clone()),
        f.binder.clone(),
        limits(),
    )
    .unwrap();
    let mut b = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        f.ids[1].local(&f.ca, CLUSTER, DOMAIN, granted),
        f.binder.clone(),
        limits(),
    )
    .unwrap();

    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;

    let TransportEvent::Connected { lane, identity, .. } = event(&mut b).await else {
        panic!("the acceptor refused a connection from an endpoint granting several lanes");
    };
    assert_eq!(lane, Lane::Control, "the lane the dialer opened");
    assert_eq!(identity.replica, Some(r(0)));
}

/// A warm connection ends when the credential that authenticated it
/// does (task-58; design Sections 10.4, 20.4).
///
/// Certificate validation happens once, at the handshake. A connection
/// left alone outlives the credential that made it, and then renewal,
/// rotation and revocation all stop reaching it: the peer whose
/// certificate was rotated away from still holds the link it already
/// had. So the credential's end is the connection's end, and a peer
/// that wants to keep talking reconnects under whatever it holds now.
#[tokio::test(flavor = "multi_thread")]
async fn a_warm_connection_ends_with_the_credential_that_authenticated_it() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let mut f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    // The leaves `a` and `b` renew to: the same nodes, with no stated end.
    f.ids
        .push(f.ca.issue("node-0", r(0), inc(1), PeerRole::Voter));
    f.ids
        .push(f.ca.issue("node-1", r(1), inc(1), PeerRole::Voter));
    let mut binder = TestBinder::new(CLUSTER, DOMAIN).expiring_at(now + 2);
    for (i, id) in f.ids.iter().enumerate() {
        if i < 2 {
            binder.register(id);
        } else {
            binder.register_until(id, None);
        }
    }
    f.binder = Arc::new(binder);
    let mut a = bind(&f, 0);
    let mut b = bind(&f, 1);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    assert!(
        matches!(event(&mut a).await, TransportEvent::Connected { .. }),
        "the connection did not negotiate"
    );
    assert!(
        matches!(event(&mut b).await, TransportEvent::Connected { .. }),
        "the connection did not negotiate"
    );

    // Both ends hold the same deadline and both enforce it, so which of
    // them closes first is a race; what is not a race is that the
    // connection is gone, and that it went for the credential rather
    // than for a fault.
    for end in [&mut a, &mut b] {
        match event(end).await {
            TransportEvent::Closed { reason, .. } => assert!(
                reason == CloseReason::Expired
                    || reason
                        == CloseReason::PeerClosed {
                            code: CloseCode::Expired as u16
                        },
                "the connection ended for {reason:?} rather than its credential"
            ),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(a.connections(), 0, "an expired connection was kept");
    assert_eq!(b.connections(), 0, "an expired connection was kept");

    // And it is not a refusal: the same peers, holding credentials that
    // have not ended, reconnect immediately. Expiry ends a connection,
    // it does not fence a node. (Each end's own leaf ended too, and a
    // node dials nothing under an expired leaf, so the two present the
    // leaves they renewed to.)
    for (end, renewed) in [(&a, &f.ids[2]), (&b, &f.ids[3])] {
        end.set_identity(renewed.chain.clone(), renewed.key.clone_key())
            .expect("the renewed leaf is presentable");
    }
    connect_lane(&a, &b, &f.ids[3], Lane::Control).await;
    assert!(
        matches!(event(&mut a).await, TransportEvent::Connected { .. }),
        "a peer whose connection expired could not reconnect"
    );
}

/// A separate collector credential is renewed on its own
/// (`set_api_client`; task-d02): API-class dials present the new leaf
/// from then on, a dialer taken before included, while what the endpoint
/// serves as -- and dials peers as -- stays the node's own leaf. `c`
/// admits only the renewed collector leaf, so it tells the two apart.
#[tokio::test(flavor = "multi_thread")]
async fn a_renewed_collector_credential_is_presented_on_api_dials_only() {
    let ca = TestCa::new();
    let a_id = ca.issue("node-a", r(0), inc(1), PeerRole::Voter);
    let b_id = ca.issue("node-b", r(1), inc(1), PeerRole::Voter);
    let c_id = ca.issue("node-c", r(2), inc(1), PeerRole::Voter);
    let old = ca.issue("node-b", r(1), inc(1), PeerRole::Frontend);
    let renewed = ca.issue("node-b", r(1), inc(1), PeerRole::Frontend);
    let mut everyone = TestBinder::new(CLUSTER, DOMAIN);
    let mut only_renewed = TestBinder::new(CLUSTER, DOMAIN);
    for id in [&a_id, &b_id, &c_id, &renewed] {
        everyone.register(id);
        only_renewed.register(id);
    }
    everyone.register(&old);
    let everyone = Arc::new(everyone);
    let bind_as = |local: coord_transport::LocalIdentity, binder: Arc<TestBinder>| {
        Transport::bind("127.0.0.1:0".parse().unwrap(), local, binder, limits()).unwrap()
    };
    let mut b_local = b_id.local(&ca, CLUSTER, DOMAIN, vec![1, 2]);
    b_local.api_client = Some(coord_transport::ClientIdentity {
        chain: old.chain.clone(),
        key: old.key.clone_key(),
    });
    let b = bind_as(b_local, everyone.clone());
    let a = bind_as(
        a_id.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
        everyone.clone(),
    );
    let mut c = bind_as(
        c_id.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
        Arc::new(only_renewed),
    );
    let c_addr = c.local_addr().unwrap();
    let dial_c = |from: &Transport| {
        let from = from.dialer();
        let expected = c_id.expected();
        async move {
            from.connect(
                c_addr,
                "node-c",
                PeerRole::Frontend,
                None,
                Lane::Unary,
                expected,
            )
            .await
        }
    };
    let dialer = b.dialer();
    assert!(
        dial_c(&b).await.is_err(),
        "`c` admitted the old collector leaf"
    );

    // An endpoint with no separate credential has none to replace.
    assert!(
        a.set_api_client(renewed.chain.clone(), renewed.key.clone_key())
            .is_err()
    );
    b.set_api_client(renewed.chain.clone(), renewed.key.clone_key())
        .expect("the renewed collector leaf is presentable");
    dial_c(&b)
        .await
        .expect("the renewed collector leaf is what an API dial presents");
    dialer
        .connect(
            c_addr,
            "node-c",
            PeerRole::Frontend,
            None,
            Lane::Unary,
            c_id.expected(),
        )
        .await
        .expect("a dialer taken before the swap presents the renewed leaf");
    // The node's own leaf is untouched: `b` still dials a peer as itself.
    connect_lane(&b, &c, &c_id, Lane::Control).await;
    loop {
        match event(&mut c).await {
            TransportEvent::Connected {
                identity,
                lane: Lane::Control,
                ..
            } => {
                assert_eq!(identity.replica, Some(r(1)));
                break;
            }
            TransportEvent::Connected { .. } | TransportEvent::Closed { .. } => {}
            other => panic!("{other:?}"),
        }
    }
}

/// A connection also ends with the leaf *this* end presented on it, and
/// nothing is dialled or accepted under that leaf once it has ended
/// (task-d02; design Sections 10.4, 20.4).
///
/// The peer's own bound says the same thing from the other side, but
/// only where the peer enforces one: a caller that holds no deadline for
/// this node would otherwise go on being served by a node whose
/// credential nobody vouches for any more. Here the far end states no
/// end for `b`'s leaf, so what closes the connection is `b`'s own rule.
/// Once `b` presents a renewed leaf, both directions work again.
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_ends_with_the_leaf_this_end_presented_and_nothing_is_made_under_it_after() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let ca = TestCa::new();
    let a_id = ca.issue("node-a", r(0), inc(1), PeerRole::Voter);
    let b_id = ca.issue("node-b", r(1), inc(1), PeerRole::Voter);
    let renewed = ca.issue("node-b", r(1), inc(1), PeerRole::Voter);
    // `a` states no end for anybody; `b` knows its own leaf ends.
    let mut a_binder = TestBinder::new(CLUSTER, DOMAIN);
    let mut b_binder = TestBinder::new(CLUSTER, DOMAIN);
    for id in [&a_id, &b_id, &renewed] {
        a_binder.register(id);
        b_binder.register(id);
    }
    b_binder.register_until(&b_id, Some(now + 3));
    let bind_as = |id: &TestIdentity, binder: TestBinder| {
        Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            id.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
            Arc::new(binder),
            limits(),
        )
        .unwrap()
    };
    let mut a = bind_as(&a_id, a_binder);
    let mut b = bind_as(&b_id, b_binder);

    connect_lane(&b, &a, &a_id, Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));

    // `b` closes it, for its own leaf; `a` hears why.
    match timeout(Duration::from_secs(8), b.next_event()).await {
        Ok(Some(TransportEvent::Closed { reason, .. })) => {
            assert_eq!(reason, CloseReason::Expired, "closed for something else");
        }
        other => panic!("the connection outlived the leaf `b` presented: {other:?}"),
    }
    match event(&mut a).await {
        TransportEvent::Closed { reason, .. } => assert_eq!(
            reason,
            CloseReason::PeerClosed {
                code: CloseCode::Expired as u16
            }
        ),
        other => panic!("{other:?}"),
    }

    // Past its end, `b` dials nothing under that leaf ...
    let a_addr = a.local_addr().unwrap();
    let dialled = b
        .connect(
            a_addr,
            "node-a",
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            a_id.expected(),
        )
        .await;
    assert!(
        matches!(dialled, Err(TransportError::CredentialExpired)),
        "dialled under an expired leaf: {dialled:?}"
    );
    // ... and accepts nothing either.
    let b_addr = b.local_addr().unwrap();
    let accepted = a
        .connect(
            b_addr,
            "node-b",
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            b_id.expected(),
        )
        .await;
    assert!(accepted.is_err(), "accepted under an expired leaf");
    match event(&mut b).await {
        TransportEvent::Closed { lane, reason, .. } => {
            assert_eq!(lane, None, "refused before any lane was negotiated");
            assert_eq!(reason, CloseReason::Expired);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(b.connections(), 0);

    // A renewed leaf opens both directions again.
    b.set_identity(renewed.chain.clone(), renewed.key.clone_key())
        .expect("the renewed leaf is presentable");
    connect_lane(&b, &a, &a_id, Lane::Control).await;
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));
    connect_lane(&a, &b, &renewed, Lane::Bulk).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
}

/// A credential with no stated end is still bounded: the age cap closes
/// the connection whatever the binder says (task-58).
///
/// The cap is the part that does not depend on anybody answering. A
/// binder that cannot say when a credential ends -- or one that says an
/// end years away -- must not produce a connection nobody ever
/// re-decides.
#[tokio::test(flavor = "multi_thread")]
async fn the_age_cap_bounds_a_connection_whose_credential_states_no_end() {
    let f = fixture_expiring(&[PeerRole::Voter, PeerRole::Voter], None);
    let capped = Limits {
        max_connection_age: Duration::from_secs(2),
        ..limits()
    };
    let mut a = bind_with(&f, 0, capped);
    let mut b = bind_with(&f, 1, capped);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    assert!(matches!(
        event(&mut b).await,
        TransportEvent::Connected { .. }
    ));
    match event(&mut a).await {
        TransportEvent::Closed { reason, .. } => assert!(
            reason == CloseReason::Expired
                || reason
                    == CloseReason::PeerClosed {
                        code: CloseCode::Expired as u16
                    },
            "the cap did not bound the connection: {reason:?}"
        ),
        other => panic!("{other:?}"),
    }
}

/// A staged CA rotation: while both roots are trusted a leaf under
/// either is accepted, and once the old root is dropped a leaf under it
/// is not (task-58; design Section 10.4).
///
/// The staging is the whole point. A fleet cannot reissue every leaf and
/// swap every trust bundle at one instant, so there has to be a window
/// in which the two overlap -- and the window has to *end*, or the root
/// being retired is retired only in the paperwork.
#[tokio::test(flavor = "multi_thread")]
async fn a_staged_ca_rotation_trusts_both_roots_and_then_only_the_new_one() {
    let old = TestCa::new();
    let new = TestCa::new();
    let outgoing = old.issue("node-old", r(0), inc(1), PeerRole::Voter);
    let incoming = new.issue("node-new", r(1), inc(1), PeerRole::Voter);
    let mut binder = TestBinder::new(CLUSTER, DOMAIN);
    binder.register(&outgoing);
    binder.register(&incoming);
    let binder = Arc::new(binder);

    // Partway through: both ends trust both roots. The node still
    // holding an old leaf and the node already holding a new one talk.
    let both = coord_transport_testkit::roots_of(&[&old, &new]);
    let listener = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        incoming.local_trusting(both.clone(), CLUSTER, DOMAIN, vec![1, 2]),
        binder.clone(),
        limits(),
    )
    .unwrap();
    let dialer = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        outgoing.local_trusting(both, CLUSTER, DOMAIN, vec![1, 2]),
        binder.clone(),
        limits(),
    )
    .unwrap();
    let mut listener = listener;
    dialer
        .connect(
            listener.local_addr().unwrap(),
            &incoming.name,
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            incoming.expected(),
        )
        .await
        .expect("a leaf under the outgoing root is still trusted");
    match event(&mut listener).await {
        TransportEvent::Connected { identity, .. } => {
            assert_eq!(identity.replica, Some(r(0)));
        }
        other => panic!("{other:?}"),
    }

    // And afterwards: the old root is dropped, and the leaf under it is
    // refused like any other untrusted certificate. Nothing about the
    // node changed -- its certificate is perfectly valid and its
    // identity is the committed one -- but the root that vouches for it
    // is no longer trusted, which is what retiring a CA has to mean.
    let only_new = coord_transport_testkit::roots_of(&[&new]);
    let rotated = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        incoming.local_trusting(only_new, CLUSTER, DOMAIN, vec![1, 2]),
        binder,
        limits(),
    )
    .unwrap();
    let refused = dialer
        .connect(
            rotated.local_addr().unwrap(),
            &incoming.name,
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            incoming.expected(),
        )
        .await;
    assert!(
        refused.is_err(),
        "a leaf under the retired root was still admitted"
    );
    assert_eq!(rotated.connections(), 0);
}

/// A renewed leaf is presented on every handshake that begins after it is
/// installed, in both directions, and a connection opened under the leaf
/// it replaced is left alone (task-d02).
///
/// Both halves are the point. A renewal that only took effect for new
/// listeners, or only for this node's own dials, would leave half its
/// links on a leaf that is about to expire; one that closed what was open
/// would turn every renewal into an outage of every link the node holds,
/// which is exactly what renewing early exists to avoid. The node `c`
/// admits only the renewed leaf, so it can tell which one `b` presented.
#[tokio::test(flavor = "multi_thread")]
async fn a_renewed_identity_is_presented_on_new_handshakes_and_open_ones_are_left_alone() {
    let ca = TestCa::new();
    let a_id = ca.issue("node-a", r(0), inc(1), PeerRole::Voter);
    let old = ca.issue("node-b", r(1), inc(1), PeerRole::Voter);
    let renewed = ca.issue("node-b", r(1), inc(1), PeerRole::Voter);
    let c_id = ca.issue("node-c", r(2), inc(1), PeerRole::Voter);
    let mut everyone = TestBinder::new(CLUSTER, DOMAIN);
    let mut only_renewed = TestBinder::new(CLUSTER, DOMAIN);
    for id in [&a_id, &renewed, &c_id] {
        everyone.register(id);
        only_renewed.register(id);
    }
    everyone.register(&old);
    let everyone = Arc::new(everyone);
    let bind_as = |id: &TestIdentity, binder: Arc<TestBinder>| {
        Transport::bind(
            "127.0.0.1:0".parse().unwrap(),
            id.local(&ca, CLUSTER, DOMAIN, vec![1, 2]),
            binder,
            limits(),
        )
        .unwrap()
    };
    let mut a = bind_as(&a_id, everyone.clone());
    let mut b = bind_as(&old, everyone.clone());
    let mut c = bind_as(&c_id, Arc::new(only_renewed));

    // A warm link under the old leaf, and a dialer taken before the
    // renewal.
    connect_lane(&a, &b, &old, Lane::Control).await;
    assert!(matches!(
        event(&mut a).await,
        TransportEvent::Connected { .. }
    ));
    let TransportEvent::Connected {
        connection: warm, ..
    } = event(&mut b).await
    else {
        panic!("the warm link did not come up");
    };
    let dialer = b.dialer();
    // `c` refuses the old leaf, which is what lets it tell the two apart.
    let b_addr = b.local_addr().unwrap();
    let refused = c
        .connect(
            b_addr,
            "node-b",
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Control,
            old.expected(),
        )
        .await;
    assert!(refused.is_err(), "the control admitted the old leaf");

    b.set_identity(renewed.chain.clone(), renewed.key.clone_key())
        .expect("the renewed leaf is presentable");

    // The warm link still carries frames: nothing was closed for the
    // renewal itself.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"after-renewal").unwrap(),
    )
    .unwrap();
    // `b` also hears the end of the handshake `c` refused above, and may
    // hear it first: that connection is not the warm link, and its close
    // is not the renewal's doing.
    loop {
        match event(&mut b).await {
            TransportEvent::PeerFrame { payload, .. } => {
                assert_eq!(payload, b"after-renewal");
                break;
            }
            TransportEvent::Closed { connection, .. } if connection != warm => {}
            other => panic!("the warm link did not survive the renewal: {other:?}"),
        }
    }
    assert!(b.linked(r(0), inc(1), Lane::Control));

    // A handshake into `b` now presents the renewed leaf...
    c.connect(
        b_addr,
        "node-b",
        PeerRole::Voter,
        Some(inc(1)),
        Lane::Control,
        renewed.expected(),
    )
    .await
    .expect("the renewed leaf was not presented to a new caller");
    assert!(matches!(
        event(&mut c).await,
        TransportEvent::Connected { .. }
    ));
    // ...and so does a dial out of it, through the dialer taken before.
    dialer
        .connect(
            c.local_addr().unwrap(),
            "node-c",
            PeerRole::Voter,
            Some(inc(1)),
            Lane::Bulk,
            c_id.expected(),
        )
        .await
        .expect("a dial after the renewal presented the old leaf");
    // The warm link is still the one it was.
    assert!(b.linked(r(0), inc(1), Lane::Control));
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_being_received_hold_no_more_than_the_receive_budget() {
    // Many streams at once each held a frame of their class, bounded only
    // by how many streams a peer may open (task-d26). What has partly
    // arrived is now bounded by its connection's window, and holds none of
    // the receive budget, so a peer that stops halfway holds nothing that
    // another waits for (task-d171). A frame takes its length once it is
    // whole, and every frame still arrives once the ones ahead are taken.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut l = limits();
    l.frame_timeout = Duration::from_secs(20);
    l.budget.receive_bytes = 1024 * 1024;
    l.budget.control_reserve = 0;
    let mut acceptor = bind_with(&f, 0, l);
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_PEER,
        &mut acceptor,
        PeerRole::Voter,
        &[],
    )
    .await;
    const STREAMS: usize = 6;
    const PAYLOAD: usize = 400 * 1024;
    let (release, _) = tokio::sync::broadcast::channel::<()>(1);
    let mut writers = Vec::new();
    for i in 0..STREAMS {
        let conn = conn.clone();
        let mut go = release.subscribe();
        writers.push(tokio::spawn(async move {
            let frame = evidence_frame(&vec![i as u8; PAYLOAD]).unwrap();
            let mut uni = conn.open_uni().await.unwrap();
            // The header and half the payload, then nothing until told.
            let half = frame.len() / 2;
            uni.write_all(&frame[..half]).await.unwrap();
            let _ = go.recv().await;
            uni.write_all(&frame[half..]).await.unwrap();
            uni.finish().unwrap();
        }));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (held, _) = acceptor.receive_budget();
    assert_eq!(held, 0, "frames partly arrived hold budget");
    release.send(()).unwrap();
    // Whole, two fit the budget, and wait for the runtime under it.
    let started = std::time::Instant::now();
    while acceptor.receive_budget().0 < 2 * PAYLOAD {
        assert!(started.elapsed() < Duration::from_secs(10), "none whole");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut arrived = 0;
    while arrived < STREAMS {
        match timeout(Duration::from_secs(20), event(&mut acceptor)).await {
            Ok(TransportEvent::PeerFrame { payload, .. }) => {
                assert_eq!(payload.len(), PAYLOAD);
                arrived += 1;
            }
            Ok(TransportEvent::Closed { reason, .. }) => panic!("{reason:?}"),
            Ok(_) => {}
            Err(_) => panic!("{arrived} of {STREAMS} frames arrived"),
        }
    }
    for w in writers {
        w.await.unwrap();
    }
    let (held, peak) = acceptor.receive_budget();
    assert_eq!(held, 0, "a frame read kept its budget");
    assert!(
        peak <= 1024 * 1024,
        "the budget held {peak} bytes at its peak"
    );
}

/// `n` evidence frames whose payloads say their place.
fn numbered(n: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| evidence_frame(format!("frame-{i}").as_bytes()).unwrap())
        .collect()
}

/// The payloads of the next `n` peer frames `t` emits, in order.
async fn payloads(t: &mut Transport, n: usize) -> Vec<Vec<u8>> {
    let mut got = Vec::new();
    while got.len() < n {
        match event(t).await {
            TransportEvent::PeerFrame { payload, .. } => got.push(payload),
            TransportEvent::Connected { .. } => {}
            other => panic!("{other:?}"),
        }
    }
    got
}

fn said(n: usize) -> Vec<Vec<u8>> {
    (0..n).map(|i| format!("frame-{i}").into_bytes()).collect()
}

/// The same payloads in any order: frames on different streams were
/// never ordered against each other, only those on one stream are.
fn sorted(mut payloads: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    payloads.sort();
    payloads
}

/// Two voters with these limits, linked on control, both told so.
async fn linked(a: Limits, b: Limits) -> (Fixture, Transport, Transport) {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut ta = bind_with(&f, 0, a);
    let mut tb = bind_with(&f, 1, b);
    connect_lane(&ta, &tb, &f.ids[1], Lane::Control).await;
    for t in [&mut ta, &mut tb] {
        assert!(matches!(event(t).await, TransportEvent::Connected { .. }));
    }
    (f, ta, tb)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_acknowledgement_cadence_asked_of_a_peer_still_delivers() {
    // task-d70: both ends ask the other to acknowledge after eight
    // packets or two milliseconds, then at the default and with nothing
    // asked. What is sent and received is unchanged; only when QUIC
    // acknowledges it moves.
    let short = Limits {
        ack_frequency: Some(coord_transport::AckFrequency {
            threshold: 8,
            max_delay: Some(Duration::from_millis(2)),
        }),
        ..limits()
    };
    let asked_nothing = Limits {
        ack_frequency: None,
        ..limits()
    };
    assert_eq!(
        Limits::default().ack_frequency,
        Some(coord_transport::AckFrequency::DEFAULT)
    );
    for cadence in [short, limits(), asked_nothing] {
        delivers_at(cadence).await;
    }
}

async fn delivers_at(cadence: Limits) {
    let (_f, a, mut b) = linked(cadence, cadence).await;
    for round in 0..5 {
        let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(10));
        assert!(sent.iter().all(Result::is_ok), "round {round}: {sent:?}");
        assert_eq!(payloads(&mut b, 10).await, said(10));
    }
    let (out, heard) = (a.peer_traffic(), b.peer_traffic());
    assert_eq!((out.sent_frames, out.sent_lost), (50, 0));
    assert_eq!(heard.received_frames, 50);
    assert!(out.datagrams_sent > 0 && heard.datagrams_received > 0);
    // Peer links are not the api plane's.
    assert_eq!(out.api, coord_transport::Datagrams::default());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turns_frames_to_one_peer_share_a_stream_in_order() {
    // task-d61: what one call queues for a peer goes on one stream, each
    // frame unchanged and in order, every one admitted and delivered on
    // its own.
    let (_f, a, mut b) = linked(limits(), limits()).await;
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(10));
    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    assert_eq!(payloads(&mut b, 10).await, said(10));
    let out = a.peer_traffic();
    assert_eq!(
        (out.sent_frames, out.sent_streams, out.sent_lost),
        (10, 1, 0)
    );
    let bytes: u64 = numbered(10).iter().map(|f| f.len() as u64).sum();
    assert_eq!(out.sent_bytes, bytes);
    let heard = b.peer_traffic();
    assert_eq!(
        (
            heard.received_frames,
            heard.received_streams,
            heard.received_bytes
        ),
        (10, 1, bytes)
    );
    let stats = a.stats(r(1), inc(1), Lane::Control).unwrap();
    assert_eq!(
        (
            stats.frames,
            stats.queue_wait.count,
            stats.credit_wait.count
        ),
        (10, 10, 1)
    );
    // QUIC's own counts are read from the open connection: datagrams
    // went each way, every one sent by a system call.
    let (out, heard) = (a.peer_traffic(), b.peer_traffic());
    assert!(
        out.datagrams_sent > 0 && heard.datagrams_received > 0,
        "{out:?} {heard:?}"
    );
    assert!(
        out.send_calls > 0 && out.send_calls <= out.datagrams_sent,
        "{out:?}"
    );
}

// One thread: the lane's sender runs only when this test yields, so it has
// parked by the time `b` reads a batch, and a frame queued under the hold
// can only leave at the release. On several threads, a sender still
// finishing the last batch drains the held frames, which the hold allows.
#[tokio::test]
async fn a_held_wake_up_leaves_the_frames_queued_until_it_is_released() {
    // task-d115, lever 8: under a hold, a send admits and queues as
    // before and its sender is woken only at the release -- once for
    // all the frames queued -- or when the hold is dropped.
    let (_f, a, mut b) = linked(limits(), limits()).await;
    // One frame first, unheld: the sender has taken every wake-up it
    // was owed and waits for the next.
    assert!(
        a.send(dest(1, Lane::Control), DOMAIN, numbered(1).remove(0))
            .is_ok()
    );
    assert_eq!(payloads(&mut b, 1).await, said(1));

    let hold = coord_transport::WakeHold::new();
    assert_eq!(hold.held_since(), None);
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(3));
    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(2));
    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    assert!(hold.held_since().is_some());
    assert!(
        timeout(Duration::from_millis(300), payloads(&mut b, 1))
            .await
            .is_err(),
        "a held frame went out"
    );
    // One lane, owed one wake-up for both calls.
    assert_eq!(hold.release(), 1);
    assert_eq!(hold.held_since(), None);
    let mut five = said(3);
    five.extend(said(2));
    assert_eq!(sorted(payloads(&mut b, 5).await), sorted(five));

    // Code with no hold at hand releases the thread's (#256 review).
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(2));
    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    assert!(
        timeout(Duration::from_millis(300), payloads(&mut b, 1))
            .await
            .is_err(),
        "a held frame went out"
    );
    assert_eq!(coord_transport::WakeHold::release_this_thread(), 1);
    assert_eq!(hold.held_since(), None);
    assert_eq!(sorted(payloads(&mut b, 2).await), sorted(said(2)));

    // Still holding after a release; dropping the hold releases.
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(2));
    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
    assert!(
        timeout(Duration::from_millis(300), payloads(&mut b, 1))
            .await
            .is_err(),
        "a held frame went out"
    );
    drop(hold);
    assert_eq!(sorted(payloads(&mut b, 2).await), sorted(said(2)));

    // No hold: a send wakes its sender at once.
    assert!(
        a.send(dest(1, Lane::Control), DOMAIN, numbered(1).remove(0))
            .is_ok()
    );
    assert_eq!(payloads(&mut b, 1).await, said(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_carries_no_more_frames_or_bytes_than_its_bounds() {
    // Four frames a stream: ten frames take three streams.
    let four = Limits {
        stream_frames: 4,
        ..limits()
    };
    let (_f, a, mut b) = linked(four, limits()).await;
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(10));
    assert!(sent.iter().all(Result::is_ok));
    assert_eq!(sorted(payloads(&mut b, 10).await), sorted(said(10)));
    assert_eq!(a.peer_traffic().sent_streams, 3);
    assert_eq!(b.peer_traffic().received_streams, 3);

    // Room for three frames' bytes a stream: ten take four. A frame
    // larger than the room goes, alone.
    let one = numbered(1)[0].len();
    let three = Limits {
        stream_bytes: 3 * one,
        ..limits()
    };
    let (_f, a, mut b) = linked(three, limits()).await;
    let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(10));
    assert!(sent.iter().all(Result::is_ok));
    assert_eq!(sorted(payloads(&mut b, 10).await), sorted(said(10)));
    assert_eq!(a.peer_traffic().sent_streams, 4);
    let big = evidence_frame(&vec![7u8; 4 * one]).unwrap();
    assert!(a.send(dest(1, Lane::Control), DOMAIN, big).is_ok());
    assert_eq!(payloads(&mut b, 1).await, vec![vec![7u8; 4 * one]]);
    assert_eq!(a.peer_traffic().sent_streams, 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_end_that_sends_one_frame_a_stream_is_sent_one_either_way() {
    // One end is set to one frame a stream, as a build before task-d61
    // is: it does not offer the capability, so neither end batches, and
    // the link carries everything it did before.
    let single = Limits {
        stream_frames: 1,
        ..limits()
    };
    for (a_limits, b_limits) in [(limits(), single), (single, limits())] {
        let (_f, mut a, mut b) = linked(a_limits, b_limits).await;
        let sent = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(5));
        assert!(sent.iter().all(Result::is_ok));
        assert_eq!(sorted(payloads(&mut b, 5).await), sorted(said(5)));
        let sent = b.send_many(dest(0, Lane::Control), DOMAIN, numbered(5));
        assert!(sent.iter().all(Result::is_ok));
        assert_eq!(sorted(payloads(&mut a, 5).await), sorted(said(5)));
        for t in [&a, &b] {
            let traffic = t.peer_traffic();
            assert_eq!((traffic.sent_frames, traffic.sent_streams), (5, 5));
            assert_eq!((traffic.received_frames, traffic.received_streams), (5, 5));
        }
    }
}

/// Frames numbered from `from`, `n` of them, and what each carries.
fn numbered_from(from: usize, n: usize) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let said: Vec<Vec<u8>> = (from..from + n)
        .map(|i| format!("frame-{i}").into_bytes())
        .collect();
    let frames = said.iter().map(|p| evidence_frame(p).unwrap()).collect();
    (frames, said)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_stream_carries_consecutive_turns_until_its_linger_passes() {
    // task-d129: a turn that comes within the linger of the last goes on
    // the stream the last left open; once the linger passes with nothing
    // queued, the stream is finished, and the next turn opens the next.
    // The idle stream outlives no receiver's frame timeout: the linger
    // is at most half of it, so the connection stays.
    let lingering = Limits {
        stream_linger: Duration::from_secs(1),
        ..limits()
    };
    let (_f, a, mut b) = linked(lingering, limits()).await;
    for turn in 0..3 {
        let (frames, said) = numbered_from(turn * 4, 4);
        assert!(
            a.send_many(dest(1, Lane::Control), DOMAIN, frames)
                .iter()
                .all(Result::is_ok)
        );
        assert_eq!(payloads(&mut b, 4).await, said, "turn {turn}");
    }
    assert_eq!(
        (a.peer_traffic().sent_frames, a.peer_traffic().sent_streams),
        (12, 1)
    );
    assert_eq!(b.peer_traffic().received_streams, 1);
    // Past the linger (and past half the frame timeout it is held to):
    // finished, nothing closed, and the next turn takes a new stream.
    tokio::time::sleep(Duration::from_millis(1800)).await;
    let (frames, said) = numbered_from(12, 2);
    assert!(
        a.send_many(dest(1, Lane::Control), DOMAIN, frames)
            .iter()
            .all(Result::is_ok)
    );
    assert_eq!(payloads(&mut b, 2).await, said);
    assert_eq!(a.peer_traffic().sent_streams, 2);
    assert_eq!(a.peer_traffic().sent_lost, 0);

    // No linger: each turn its own stream, as before task-d129.
    let at_once = Limits {
        stream_linger: Duration::ZERO,
        ..limits()
    };
    let (_f, a, mut b) = linked(at_once, limits()).await;
    for turn in 0..3 {
        let (frames, said) = numbered_from(turn * 4, 4);
        assert!(
            a.send_many(dest(1, Lane::Control), DOMAIN, frames)
                .iter()
                .all(Result::is_ok)
        );
        assert_eq!(payloads(&mut b, 4).await, said, "turn {turn}");
    }
    assert_eq!(a.peer_traffic().sent_streams, 3);
    assert_eq!(b.peer_traffic().received_streams, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_kept_across_turns_rotates_within_what_any_receiver_reads() {
    // task-d129 against a receiver that grants only `0x0020`'s bound
    // (this build's receiver reads exactly that, as the release before
    // it did): six hundred frames over sixty turns on one lane, with the
    // sender at the bound's 256 frames a stream. The sender finishes a
    // stream at 256 and opens the next, so no stream carries more, every
    // frame is delivered, and nothing closes. A turn split across two
    // streams is ordered within each, not across them, as ever.
    let most = coord_transport::MAX_FRAMES_PER_STREAM;
    let lingering = Limits {
        stream_frames: most,
        stream_bytes: 1 << 20,
        stream_linger: Duration::from_secs(1),
        ..limits()
    };
    let (_f, a, mut b) = linked(lingering, limits()).await;
    for turn in 0..60 {
        let (frames, said) = numbered_from(turn * 10, 10);
        assert!(
            a.send_many(dest(1, Lane::Control), DOMAIN, frames)
                .iter()
                .all(Result::is_ok)
        );
        assert_eq!(
            sorted(payloads(&mut b, 10).await),
            sorted(said),
            "turn {turn}"
        );
    }
    let (out, heard) = (a.peer_traffic(), b.peer_traffic());
    assert_eq!((out.sent_frames, out.sent_lost), (600, 0));
    // 256, 256 and the 88 left: three streams, the last still open.
    assert_eq!(out.sent_streams, 3);
    assert_eq!((heard.received_frames, heard.received_streams), (600, 3));
    assert!(
        timeout(Duration::from_millis(1800), b.next_event())
            .await
            .is_err(),
        "nothing more, and no close"
    );
}

/// A raw peer that offers several frames a stream, or not, negotiated
/// with `acceptor`.
async fn raw_peer(
    f: &Fixture,
    acceptor: &mut Transport,
    batched: bool,
) -> (quinn::Endpoint, quinn::Connection, quinn::SendStream) {
    raw_peer_with(f, acceptor, batched, quinn::TransportConfig::default()).await
}

/// [`raw_peer`], its QUIC set by `transport`.
async fn raw_peer_with(
    f: &Fixture,
    acceptor: &mut Transport,
    batched: bool,
    transport: quinn::TransportConfig,
) -> (quinn::Endpoint, quinn::Connection, quinn::SendStream) {
    let client = raw_client_with(f, &f.ids[1], ALPN_PEER, Arc::new(transport));
    let conn = client
        .connect(acceptor.local_addr().unwrap(), &f.ids[0].name)
        .unwrap()
        .await
        .unwrap();
    let (mut send, _recv) = conn.open_bi().await.unwrap();
    let mut caps = vec![1, Lane::Control.capability()];
    if batched {
        caps.push(coord_transport::CAPABILITY_FRAMES_PER_STREAM);
    }
    send.write_all(&hello_with(PeerRole::Voter, CLUSTER, Some(inc(1)), caps))
        .await
        .unwrap();
    match event(acceptor).await {
        TransportEvent::Connected { identity, .. } => assert_eq!(
            identity
                .capabilities
                .contains(&coord_transport::CAPABILITY_FRAMES_PER_STREAM),
            batched
        ),
        other => panic!("{other:?}"),
    }
    (client, conn, send)
}

/// What `acceptor` emitted for one stream of `frames` from a raw peer:
/// the payloads it delivered, and how it closed the connection if it
/// did.
async fn one_stream(batched: bool, frames: Vec<Vec<u8>>) -> (Vec<Vec<u8>>, Option<CloseReason>) {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, batched).await;
    let mut uni = conn.open_uni().await.unwrap();
    // The acceptor may refuse the stream, and close the connection, before
    // all of it is written.
    for frame in &frames {
        if uni.write_all(frame).await.is_err() {
            break;
        }
    }
    let _ = uni.finish();
    let mut got = Vec::new();
    loop {
        match timeout(Duration::from_secs(2), acceptor.next_event()).await {
            Ok(Some(TransportEvent::PeerFrame { payload, .. })) => got.push(payload),
            Ok(Some(TransportEvent::Closed { reason, .. })) => return (got, Some(reason)),
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => return (got, None),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_stream_carries_several_frames_only_where_that_was_granted() {
    // Granted: three frames on one stream are three frames, in order,
    // and the connection stays.
    let (got, closed) = one_stream(true, numbered(3)).await;
    assert_eq!(got, said(3));
    assert!(closed.is_none(), "{closed:?}");

    // Not granted: one frame a stream, as before. A second is trailing
    // bytes, and closes the connection without being delivered.
    let (got, closed) = one_stream(false, numbered(2)).await;
    assert!(got.is_empty(), "{got:?}");
    assert!(
        matches!(closed, Some(CloseReason::Malformed(ref m)) if m.contains("Trailing")),
        "{closed:?}"
    );

    // Granted, but past the protocol's bound: what came before it was
    // delivered, the stream past it was not, and the connection closes.
    let most = coord_transport::MAX_FRAMES_PER_STREAM;
    let (got, closed) = one_stream(true, numbered(most + 1)).await;
    assert_eq!(got, said(most));
    assert!(
        matches!(closed, Some(CloseReason::Malformed(ref m)) if m.contains("more than")),
        "{closed:?}"
    );

    // Granted, and a frame in the middle is not peer evidence: the one
    // before it is delivered, nothing after it, and the connection
    // closes. No batch turns a bad frame into a good one.
    let mut frames = numbered(3);
    frames[1] = evidence_with(0x0100, 1, b"not-evidence");
    let (got, closed) = one_stream(true, frames).await;
    assert_eq!(got, said(1));
    assert!(
        matches!(closed, Some(CloseReason::Malformed(ref m)) if m.contains("peer frame")),
        "{closed:?}"
    );

    // Granted, and the stream ends inside its second frame: the first
    // is delivered, the part is not.
    let mut frames = numbered(2);
    let cut = frames[1].len() - 3;
    frames[1].truncate(cut);
    let (got, closed) = one_stream(true, frames).await;
    assert_eq!(got, said(1));
    assert!(
        matches!(closed, Some(CloseReason::Malformed(ref m)) if m.contains("Truncated")),
        "{closed:?}"
    );

    // Granted, and a stream with no frame at all is as truncated as one
    // that ends inside its frame.
    let (got, closed) = one_stream(true, Vec::new()).await;
    assert!(got.is_empty());
    assert!(
        matches!(closed, Some(CloseReason::Malformed(ref m)) if m.contains("Truncated")),
        "{closed:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_that_cannot_be_sent_is_lost_whole_and_counted_so() {
    // b takes one control stream at a time and holds one event, and
    // never reads: its first stream stays open, so a's next stream never
    // gets credit. That batch is lost, every frame of it counted, and
    // none of it is delivered when b reads again: a refused stream is a
    // loss the counts show, not a quiet peer and not a success.
    let mut stalled = limits();
    stalled.event_queue = 1;
    stalled.lanes[Lane::Control.index()].max_uni_streams = 1;
    let quick = Limits {
        frame_timeout: Duration::from_millis(500),
        stream_frames: 4,
        ..limits()
    };
    let (_f, a, mut b) = linked(quick, stalled).await;
    let first = a.send_many(dest(1, Lane::Control), DOMAIN, numbered(4));
    assert!(first.iter().all(Result::is_ok));
    let second: Vec<Vec<u8>> = (0..4)
        .map(|i| evidence_frame(format!("lost-{i}").as_bytes()).unwrap())
        .collect();
    // Admitted to the queue is all a send's success ever meant.
    assert!(
        a.send_many(dest(1, Lane::Control), DOMAIN, second)
            .iter()
            .all(Result::is_ok)
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while a.peer_traffic().sent_lost_streams == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the second batch was never refused"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let out = a.peer_traffic();
    assert_eq!((out.sent_frames, out.sent_streams), (4, 1));
    assert_eq!((out.sent_lost, out.sent_lost_streams), (4, 1));
    assert_eq!(a.stats(r(1), inc(1), Lane::Control).unwrap().refused, 4);
    // b reads again: the first batch, all of it, and nothing of the
    // second.
    assert_eq!(payloads(&mut b, 4).await, said(4));
    assert!(
        timeout(Duration::from_millis(500), b.next_event())
            .await
            .is_err(),
        "nothing past the first batch"
    );
    assert_eq!(b.peer_traffic().received_frames, 4);
}

/// A UDP relay a test can black-hole: what a killed process looks like
/// to its peers, which hear nothing from it again, not even a close.
struct Relay {
    addr: std::net::SocketAddr,
    open: Arc<std::sync::atomic::AtomicBool>,
}

impl Relay {
    /// Packets to `addr` go to `to`, and its answers back to whoever sent
    /// the last packet, until [`Relay::cut`].
    async fn to(to: std::net::SocketAddr) -> Relay {
        use std::sync::atomic::{AtomicBool, Ordering};
        let front = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let back = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        back.connect(to).await.unwrap();
        let addr = front.local_addr().unwrap();
        let open = Arc::new(AtomicBool::new(true));
        let client = Arc::new(std::sync::Mutex::new(None));
        {
            let (front, back, open, client) =
                (front.clone(), back.clone(), open.clone(), client.clone());
            tokio::spawn(async move {
                let mut buf = vec![0; 65536];
                while let Ok((n, from)) = front.recv_from(&mut buf).await {
                    *client.lock().unwrap() = Some(from);
                    if open.load(Ordering::SeqCst) {
                        let _ = back.send(&buf[..n]).await;
                    }
                }
            });
        }
        {
            let open = open.clone();
            tokio::spawn(async move {
                let mut buf = vec![0; 65536];
                while let Ok(n) = back.recv(&mut buf).await {
                    let to = *client.lock().unwrap();
                    if let Some(to) = to
                        && open.load(Ordering::SeqCst)
                    {
                        let _ = front.send_to(&buf[..n], to).await;
                    }
                }
            });
        }
        Relay { addr, open }
    }

    /// Nothing passes from here on, either way.
    fn cut(&self) {
        self.open.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A peer frame whose write misses its deadline ends its stream in a
/// reset, not a normal end (#406 flake). QUIC may already have taken part
/// of the frame, and a stream that ends normally inside a frame is one
/// the peer reads as truncated, a violation it closes the whole
/// connection for.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_frame_its_write_deadline_cut_short_is_reset_not_finished() {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind_with(
        &f,
        0,
        Limits {
            frame_timeout: Duration::from_millis(500),
            ..limits()
        },
    );
    // The peer grants 64 KiB a stream and reads nothing until the write
    // has missed its deadline.
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(quinn::VarInt::from_u32(64 * 1024));
    let (_client, conn, _control) = raw_peer_with(&f, &mut acceptor, false, transport).await;
    acceptor
        .send(
            dest(1, Lane::Control),
            DOMAIN,
            evidence_frame(&vec![3u8; 200 * 1024]).unwrap(),
        )
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while acceptor.peer_traffic().sent_lost_streams == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the write never missed its deadline"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut recv = timeout(Duration::from_secs(5), conn.accept_uni())
        .await
        .expect("the stream was opened")
        .unwrap();
    let (part, reset) = read_until_end(&mut recv).await;
    assert!(reset, "the stream ended normally after {part} bytes");

    // The connection still carries frames, and once the peer has the
    // reset, the reset stream's bytes are given back (#419 review: quinn
    // forgets an acknowledged reset without waking a waiter). That they
    // stay counted while the reset is not yet acknowledged is
    // a_write_that_times_out_on_a_kept_stream_keeps_its_earlier_turns_counted.
    let next = evidence_frame(&[4u8; 1000]).unwrap();
    let next_len = next.len();
    acceptor.send(dest(1, Lane::Control), DOMAIN, next).unwrap();
    let mut recv = timeout(Duration::from_secs(5), conn.accept_uni())
        .await
        .expect("the next stream was opened")
        .unwrap();
    assert_eq!(read_until_end(&mut recv).await, (next_len, false));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (destination, _) = acceptor.budget_of(r(1), inc(1)).expect("still linked");
        let (node, _) = acceptor.node_budget();
        if (destination, node) == (0, 0) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "still counted: destination {destination}, node {node}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// task-d129 (#410 review): a write that times out on a stream kept
/// across turns leaves every byte on that stream counted against both
/// budgets until the stream stops, those of the earlier turn included:
/// QUIC may still be delivering them, so the credit is not free yet.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_that_times_out_on_a_kept_stream_keeps_its_earlier_turns_counted() {
    let mut lingering = Limits {
        handshake_timeout: Duration::from_secs(3),
        frame_timeout: Duration::from_millis(800),
        stream_linger: Duration::from_millis(300),
        ..limits()
    };
    lingering.lanes[Lane::Control.index()].send_window = 4096;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let a = bind_with(&f, 0, lingering);
    let b = bind_with(&f, 1, limits());
    let relay = Relay::to(b.local_addr().unwrap()).await;
    a.connect(
        relay.addr,
        &f.ids[1].name,
        PeerRole::Voter,
        Some(inc(1)),
        Lane::Control,
        f.ids[1].expected(),
    )
    .await
    .unwrap();
    // Nothing more passes either way: what is written stays QUIC's.
    relay.cut();
    let first = evidence_frame(&[1u8; 1000]).unwrap();
    let first_len = first.len();
    assert!(a.send(dest(1, Lane::Control), DOMAIN, first).is_ok());
    tokio::time::sleep(Duration::from_millis(80)).await;
    // Past the send window: its write cannot finish, and times out.
    assert!(
        a.send(
            dest(1, Lane::Control),
            DOMAIN,
            evidence_frame(&[2u8; 16_000]).unwrap()
        )
        .is_ok()
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while a.peer_traffic().sent_lost_streams == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the second write never timed out"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let out = a.peer_traffic();
    assert_eq!((out.sent_streams, out.sent_lost_streams), (1, 1), "{out:?}");
    let (destination, _) = a.budget_of(r(1), inc(1)).expect("still linked");
    let (node, _) = a.node_budget();
    assert!(
        destination >= first_len && node >= first_len,
        "the first turn's {first_len} bytes are still QUIC's: destination {destination}, node {node}"
    );
}

/// A voter killed and started again under the same incarnation has its
/// link back within the peer plane's idle timeout, not the transport's
/// default (task-d82).
///
/// Its peer keeps the connection it dialled to the dead process until
/// that connection's idle timeout, and the lane rule keeps the one whose
/// dialler has the lower identity, so the restarted voter's dials lose to
/// it until then. On the Jepsen runner a leader back within the default
/// 30 s was locked out that long while its peers promised its ballots.
#[tokio::test(flavor = "multi_thread")]
async fn a_voter_restarted_under_its_incarnation_is_linked_again_within_the_peer_idle_timeout() {
    let limits = || Limits {
        handshake_timeout: Duration::from_secs(3),
        frame_timeout: Duration::from_secs(3),
        ..Limits::node()
    };
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut a = bind_with(&f, 0, limits());
    let b = bind_with(&f, 1, limits());
    // r0 dials r1, as the lower identity's connection is the one a pair
    // keeps.
    let relay = Relay::to(b.local_addr().unwrap()).await;
    a.connect(
        relay.addr,
        &f.ids[1].name,
        PeerRole::Voter,
        Some(inc(1)),
        Lane::Control,
        f.ids[1].expected(),
    )
    .await
    .unwrap();
    assert!(a.linked(r(1), inc(1), Lane::Control));

    // Killed: nothing more reaches r0 from it.
    relay.cut();
    drop(b);
    let killed = std::time::Instant::now();

    // Started again on another socket, under the same identity, it dials
    // r0 as coordd's re-dial does (task-d03) until a frame from r0 reaches
    // it.
    let mut b = bind_with(&f, 1, limits());
    let bound = Duration::from_secs(8);
    let mut reached = false;
    while killed.elapsed() < bound && !reached {
        let _ = b
            .connect(
                a.local_addr().unwrap(),
                &f.ids[0].name,
                PeerRole::Voter,
                Some(inc(1)),
                Lane::Control,
                f.ids[0].expected(),
            )
            .await;
        let _ = a.send(
            dest(1, Lane::Control),
            DOMAIN,
            evidence_frame(b"r0").unwrap(),
        );
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while let Ok(Some(event)) = tokio::time::timeout_at(deadline, b.next_event()).await {
            if matches!(event, TransportEvent::PeerFrame { ref payload, .. } if payload == b"r0") {
                reached = true;
                break;
            }
        }
        while let Ok(Some(_)) = timeout(Duration::from_millis(1), a.next_event()).await {}
    }
    assert!(
        reached,
        "r1 restarted was not linked to r0 within {bound:?} of its kill"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_waiting_for_the_runtime_keep_their_receive_budget() {
    // A frame read whole used to give its receive budget back as its read
    // returned, and then wait in the lane's event queue, so the queues
    // held up to their depth in frames whatever the budget said (#312
    // finding 5). The budget now goes with the event until the runtime
    // takes it: frames past it wait unread, and each arrives once the
    // runtime takes one ahead of it.
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut l = limits();
    l.frame_timeout = Duration::from_secs(20);
    l.budget.receive_bytes = 1024 * 1024;
    l.budget.control_reserve = 0;
    let mut acceptor = bind_with(&f, 0, l);
    let (_client, conn, _control) = negotiated(
        &f,
        &f.ids[1],
        ALPN_PEER,
        &mut acceptor,
        PeerRole::Voter,
        &[],
    )
    .await;
    const STREAMS: usize = 6;
    const PAYLOAD: usize = 400 * 1024;
    let mut writers = Vec::new();
    for i in 0..STREAMS {
        let conn = conn.clone();
        writers.push(tokio::spawn(async move {
            let frame = evidence_frame(&vec![i as u8; PAYLOAD]).unwrap();
            let mut uni = conn.open_uni().await.unwrap();
            uni.write_all(&frame).await.unwrap();
            uni.finish().unwrap();
        }));
    }
    // Nothing is taken: what was read waits in the queue, and holds its
    // budget while it does.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let (held, _) = acceptor.receive_budget();
    assert!(
        held >= 2 * PAYLOAD,
        "{held} bytes held by the frames waiting in the queue"
    );
    assert!(held <= 1024 * 1024, "{held} bytes held past the budget");
    let mut arrived = 0;
    while arrived < STREAMS {
        match timeout(Duration::from_secs(20), event(&mut acceptor)).await {
            Ok(TransportEvent::PeerFrame { payload, .. }) => {
                assert_eq!(payload.len(), PAYLOAD);
                arrived += 1;
            }
            Ok(TransportEvent::Closed { reason, .. }) => panic!("{reason:?}"),
            Ok(_) => {}
            Err(_) => panic!("{arrived} of {STREAMS} frames arrived"),
        }
    }
    for w in writers {
        w.await.unwrap();
    }
    let (held, peak) = acceptor.receive_budget();
    assert_eq!(held, 0, "a frame taken kept its budget");
    assert!(
        peak <= 1024 * 1024,
        "the budget held {peak} bytes at its peak"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_destination_is_refused_at_its_queued_bytes_and_control_keeps_its_reserve() {
    // The queue of a destination that stopped reading held up to its
    // depth in frames, whatever their size (#312 finding 5). A frame now
    // holds its bytes from the queue until they are in flight, so the
    // queue is refused at its bytes long before its depth, and the
    // control lane still has the reserve.
    const QUEUED: usize = 128 * 1024;
    const RESERVE: usize = 32 * 1024;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut l = tight_limits();
    l.lanes[Lane::Bulk.index()].queue_depth = 64;
    l.budget.control_reserve = RESERVE;
    l.budget.destination_bytes = 64 * 1024;
    l.budget.node_bytes = 128 * 1024;
    l.budget.queued_bytes = QUEUED;
    l.budget.node_queued_bytes = 4 * QUEUED;
    let a = bind_with(&f, 0, l);
    let mut b = bind_with(&f, 1, l);
    connect_lane(&a, &b, &f.ids[1], Lane::Control).await;
    connect_lane(&a, &b, &f.ids[1], Lane::Bulk).await;
    for lane in [Lane::Control, Lane::Bulk] {
        assert!(matches!(
            event_in(&mut b, lane).await,
            TransportEvent::Connected { .. }
        ));
    }
    // b never reads its bulk lane again.
    let mut admitted = 0;
    let refused = loop {
        match a.send(dest(1, Lane::Bulk), DOMAIN, bulk_frame(0xbb)) {
            Ok(()) => admitted += 1,
            Err(SendError::QueueFull { lane: Lane::Bulk }) => break true,
            Err(e) => panic!("{e:?}"),
        }
        if admitted > 200 {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert!(refused, "bulk was never refused after {admitted} frames");
    let bulk = a.stats(r(1), inc(1), Lane::Bulk).unwrap();
    assert!(
        bulk.queued < 64,
        "refused at {} queued frames, its depth",
        bulk.queued
    );
    let (queued, peak) = a.queued_of(r(1), inc(1)).unwrap();
    assert!(
        peak <= QUEUED - RESERVE,
        "bulk held {peak} queued bytes, past its share"
    );
    assert!(
        queued + 21 * 1024 > QUEUED - RESERVE,
        "refused with {queued} bytes queued"
    );
    assert_eq!(a.node_queued().0, queued);
    // Control is still admitted, and arrives.
    a.send(
        dest(1, Lane::Control),
        DOMAIN,
        evidence_frame(b"vote-while-bulk-stalls").unwrap(),
    )
    .unwrap();
    match event_in(&mut b, Lane::Control).await {
        TransportEvent::PeerFrame { payload, .. } => {
            assert_eq!(payload, b"vote-while-bulk-stalls");
        }
        other => panic!("{other:?}"),
    }
    // Draining bulk at b lets the backlog through, and gives the queued
    // bytes back.
    let mut drained = 0;
    while drained < admitted {
        match timeout(Duration::from_secs(5), b.next_event_in(Lane::Bulk)).await {
            Ok(Some(TransportEvent::PeerFrame {
                lane: Lane::Bulk, ..
            })) => drained += 1,
            Ok(Some(_)) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(a.queued_of(r(1), inc(1)).unwrap().0, 0);
    assert_eq!(a.node_queued().0, 0);
}

/// Deliveries of these lengths to a caller bound with `limits_of_caller`
/// that takes none of them, then a 200 KiB answer to its question: how
/// long the answer took, and the deliveries the caller then takes.
async fn answer_behind(limits_of_caller: Limits, deliveries: &[usize]) -> (Duration, usize) {
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut node = bind(&f, 0);
    let mut caller = bind_with(&f, 1, limits_of_caller);
    let connection = asked_on(&f, &caller, &node).await;
    let at_node = match event(&mut node).await {
        TransportEvent::Connected { connection, .. } => connection,
        other => panic!("{other:?}"),
    };
    let mut sent = 0;
    let started = std::time::Instant::now();
    while sent < deliveries.len() {
        // A longer one goes once those before it have arrived.
        if sent > 0 && deliveries[sent] > deliveries[sent - 1] {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let delivery = encode_frame(
            KIND_SESSION_BIND_ACK,
            SESSION_BIND_VERSION,
            &vec![1u8; deliveries[sent]],
        )
        .unwrap();
        match node.send(Destination::Connection(at_node), DOMAIN, delivery) {
            Ok(()) => sent += 1,
            Err(SendError::QueueFull { .. }) => {
                assert!(started.elapsed() < Duration::from_secs(20), "{sent} sent");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"q").unwrap();
    let started = std::time::Instant::now();
    let answered = tokio::join!(
        caller.request(connection, question, Duration::from_secs(5)),
        async {
            loop {
                if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                    responder
                        .respond(
                            encode_frame(
                                KIND_SESSION_BIND_ACK,
                                SESSION_BIND_VERSION,
                                &vec![2u8; 200 * 1024],
                            )
                            .unwrap(),
                        )
                        .await
                        .unwrap();
                    return;
                }
            }
        }
    )
    .0;
    let waited = started.elapsed();
    let answer = answered.expect("the answer was read");
    assert_eq!(answer.payload.len(), 200 * 1024);
    let mut taken = 0;
    while taken < deliveries.len() {
        match timeout(Duration::from_secs(10), event(&mut caller)).await {
            Ok(TransportEvent::ApiDelivery { frame, .. }) => {
                assert!(deliveries.contains(&frame.payload.len()));
                taken += 1;
            }
            Ok(_) => {}
            Err(_) => break,
        }
    }
    (waited, taken)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_is_read_while_deliveries_wait_for_the_caller() {
    // A caller that waits on its answer takes no events meanwhile. The
    // deliveries waiting for it on the same connection must not hold the
    // answer back: neither by the receive budget (the answer is read
    // under its own) nor by the connection's flow-control window (a
    // delivery is read whole and gives its budget back, so its bytes do
    // not sit unread in QUIC's window) (#406 review).
    //
    // Twelve deliveries with a small budget are what #419 met under load:
    // 10.5 MiB, more than that budget and the unary connection's 8 MiB
    // window together, so the budget, taken from a frame's header on, and
    // the window could wait on each other (task-d171).
    let mut small = limits();
    small.budget.receive_bytes = 1024 * 1024;
    small.budget.control_reserve = 0;
    for (caller, deliveries) in [(small, 12), (limits(), 82)] {
        let (waited, taken) = answer_behind(caller, &vec![900 * 1024; deliveries]).await;
        assert!(
            waited < Duration::from_secs(2),
            "behind {deliveries} deliveries the answer waited {waited:?}"
        );
        assert_eq!(taken, deliveries);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_is_read_while_a_delivery_waits_for_a_reader() {
    // The caller's event queue takes one event and it has four readers.
    // Small deliveries fill both, and each reader waits for the queue. One
    // more, of 900 KiB, then has no reader, and fills the connection's
    // window with bytes nobody reads. The answer still comes, though the
    // caller takes no event until it has it (#470 review).
    let mut caller = limits();
    caller.event_queue = 1;
    let unary = &mut caller.lanes[Lane::Unary.index()];
    unary.max_bidi_streams = 4;
    unary.receive_window = 256 * 1024;
    let mut deliveries = vec![1024; 5];
    deliveries.push(900 * 1024);
    let (waited, taken) = answer_behind(caller, &deliveries).await;
    assert!(
        waited < Duration::from_secs(2),
        "the answer waited {waited:?}"
    );
    assert_eq!(taken, deliveries.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_frame_on_a_batched_stream_holds_its_header_until_taken() {
    // A frame that is only its header is whole as soon as its header is
    // in. It still takes its length from the receive budget before it is
    // handed out, and keeps it while it waits (#406 review).
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, true).await;
    let mut uni = conn.open_uni().await.unwrap();
    for _ in 0..2 {
        uni.write_all(&evidence_frame(&[]).unwrap()).await.unwrap();
    }
    uni.finish().unwrap();
    let started = std::time::Instant::now();
    while acceptor.receive_budget().0 < 2 * HEADER_LEN {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{} bytes held by two empty frames",
            acceptor.receive_budget().0
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(acceptor.receive_budget().0, 2 * HEADER_LEN);
    for _ in 0..2 {
        match event(&mut acceptor).await {
            TransportEvent::PeerFrame { payload, .. } => assert!(payload.is_empty()),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(acceptor.receive_budget().0, 0);
}

/// Take `n` peer frames of `len` bytes each from `t`, failing on a close.
async fn take_frames(t: &mut Transport, n: usize, len: usize) {
    let mut arrived = 0;
    while arrived < n {
        match timeout(Duration::from_secs(20), t.next_event()).await {
            Ok(Some(TransportEvent::PeerFrame { payload, .. })) => {
                assert_eq!(payload.len(), len);
                arrived += 1;
            }
            Ok(Some(TransportEvent::Closed { reason, .. })) => {
                panic!("closed after {arrived} of {n} frames: {reason:?}")
            }
            Ok(Some(_)) => {}
            other => panic!("{arrived} of {n} frames arrived: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_frame_under_way_ends_while_others_fill_the_window() {
    // #419's wait, in the order that always meets it (task-d171). One
    // frame is half sent and holds what the receiver gives a frame under
    // way. Then twenty more fill the connection's flow-control window
    // while they wait behind it, so the first one's rest has no credit
    // left to arrive on. The receive budget used to be taken from a
    // frame's header on, so here the budget, which fits one frame, waited
    // on the window and the window on the budget, until the frame deadline
    // closed the connection. The runtime takes every frame as it comes.
    const PAYLOAD: usize = 900 * 1024;
    const OTHERS: usize = 20;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut l = limits();
    l.budget.receive_bytes = 1024 * 1024;
    l.budget.control_reserve = 0;
    let mut acceptor = bind_with(&f, 0, l);
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, false).await;
    let frame = evidence_frame(&vec![7u8; PAYLOAD]).unwrap();
    // Every byte the others can send unread, at 256 KiB a stream, is more
    // than the control lane's window.
    assert!(OTHERS as u64 * 256 * 1024 > LaneLimits::CONTROL.receive_window);
    let mut first = conn.open_uni().await.unwrap();
    first.write_all(&frame[..PAYLOAD / 2]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut writers = Vec::new();
    for _ in 0..OTHERS {
        let mut uni = conn.open_uni().await.unwrap();
        let frame = frame.clone();
        writers.push(tokio::spawn(async move {
            uni.write_all(&frame).await?;
            uni.finish().unwrap();
            Ok::<_, quinn::WriteError>(())
        }));
    }
    let rest = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Its stream fails if the connection was closed over the wait:
        // the frames taken below say so.
        let _ = first.write_all(&frame[PAYLOAD / 2..]).await;
        let _ = first.finish();
    };
    tokio::join!(rest, take_frames(&mut acceptor, OTHERS + 1, PAYLOAD));
    for w in writers {
        w.await.unwrap().unwrap();
    }
    assert_eq!(acceptor.receive_budget().0, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_large_frames_at_once_all_arrive_within_their_window() {
    // Sixty-four frames of 900 KiB, sent side by side, are fourteen times
    // the control lane's window. A receiver that read each as its bytes
    // came, and stopped once the parts it held reached the window, would
    // stop with every frame begun and none whole (task-d171).
    const PAYLOAD: usize = 900 * 1024;
    const FRAMES: usize = 64;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut acceptor = bind(&f, 0);
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, false).await;
    let frame = evidence_frame(&vec![7u8; PAYLOAD]).unwrap();
    let mut writers = Vec::new();
    for _ in 0..FRAMES {
        let mut uni = conn.open_uni().await.unwrap();
        let frame = frame.clone();
        writers.push(tokio::spawn(async move {
            uni.write_all(&frame).await?;
            uni.finish().unwrap();
            Ok::<_, quinn::WriteError>(())
        }));
    }
    take_frames(&mut acceptor, FRAMES, PAYLOAD).await;
    for w in writers {
        w.await.unwrap().unwrap();
    }
    assert_eq!(acceptor.receive_budget().0, 0);
}

/// Whether a voter can write the whole of a second large frame to an
/// endpoint that serves `plane`, while the first has only begun to arrive
/// and the second waits for its turn: nobody reads it, so a stream's window
/// is all there is for it.
async fn a_waiting_frame_is_written_whole(plane: Option<Class>) -> bool {
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut local = f.ids[0].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]);
    local.serves = plane;
    let mut acceptor = Transport::bind(
        "127.0.0.1:0".parse().unwrap(),
        local,
        f.binder.clone(),
        limits(),
    )
    .unwrap();
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, false).await;
    let frame = evidence_frame(&vec![7u8; 2 * 1024 * 1024]).unwrap();
    let mut first = conn.open_uni().await.unwrap();
    first.write_all(&frame[..1024]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut second = conn.open_uni().await.unwrap();
    timeout(Duration::from_millis(500), second.write_all(&frame))
        .await
        .is_ok_and(|written| written.is_ok())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_log_frame_fits_a_streams_window_where_voters_are_served_alone() {
    // A frame longer than its stream's window takes a round trip for each
    // window of it, and the lane waits behind it. What an accepted
    // connection gives a stream is set before the other end says who it
    // is, so a wide one is for the endpoint no client reaches.
    assert!(a_waiting_frame_is_written_whole(Some(Class::Peer)).await);
    assert!(!a_waiting_frame_is_written_whole(None).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_frontend_has_more_requests_in_flight_than_a_client() {
    // A region's frontend forwards every write of its callers on one
    // connection to the leader, where each waits for the domain. At the 64
    // a client has, the 65th would wait out the answer of the first.
    let limits = limits();
    for (role, most) in [
        (PeerRole::Frontend, limits.forwarded_requests),
        (PeerRole::KineCollector, limits.forwarded_requests),
        (PeerRole::Client, limits.lanes[1].max_bidi_streams),
    ] {
        let f = fixture(&[PeerRole::Voter, role]);
        let mut node = bind_with(&f, 0, limits);
        let (_client, conn, _control) =
            negotiated_on(&f, &f.ids[1], ALPN_API, &mut node, role, Lane::Unary, &[]).await;
        // The control stream is one of them.
        let mut asked = Vec::new();
        while let Ok(stream) = timeout(Duration::from_millis(300), conn.open_bi()).await {
            let (mut send, recv) = stream.unwrap();
            let question = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, b"q").unwrap();
            send.write_all(&question).await.unwrap();
            send.finish().unwrap();
            asked.push(recv);
        }
        assert_eq!(asked.len() + 1, most as usize, "{role:?}");
        // The node has read every one of them, with none answered.
        let mut waiting = Vec::new();
        while waiting.len() < asked.len() {
            if let TransportEvent::ApiRequest { responder, .. } = event(&mut node).await {
                waiting.push(responder);
            }
        }
    }
}

/// How many deliveries a node gets rid of to a caller that dialed it as a
/// `role` and takes none of them, before its queue for it is full.
async fn deliveries_out(role: PeerRole) -> usize {
    let f = fixture(&[PeerRole::Voter, role]);
    let mut node = bind(&f, 0);
    let mut idle = limits();
    idle.event_queue = 1;
    let caller = bind_with(&f, 1, idle);
    let address = node.local_addr().unwrap();
    let (name, expected) = (&f.ids[0].name, f.ids[0].expected());
    caller
        .connect(address, name, role, None, Lane::Unary, expected)
        .await
        .unwrap();
    let to = match event(&mut node).await {
        TransportEvent::Connected { connection, .. } => Destination::Connection(connection),
        other => panic!("{other:?}"),
    };
    let delivery = encode_frame(KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION, b"d").unwrap();
    let (mut sent, mut full) = (0, 0);
    while full < 30 {
        match node.send(to, DOMAIN, delivery.clone()) {
            Ok(()) => (sent, full) = (sent + 1, 0),
            Err(SendError::QueueFull { .. }) => {
                full += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
    sent
}

#[tokio::test(flavor = "multi_thread")]
async fn a_leader_has_more_results_out_to_a_frontend_than_to_a_client() {
    // What the leader sends a region comes on streams that it opens, and
    // the end that dialed says how many. Each is taken for a round trip.
    let unary = limits().lanes[Lane::Unary.index()];
    for (role, streams) in [
        (PeerRole::Frontend, limits().forwarded_requests),
        (PeerRole::Client, unary.max_bidi_streams),
    ] {
        // As many have been read and wait for the caller to take them, as
        // many again are on streams that it has not begun to read, and then
        // the node's queue fills.
        let least = 2 * streams as usize;
        let sent = deliveries_out(role).await;
        assert!(
            (least..=least + unary.queue_depth + 2).contains(&sent),
            "{role:?}: {sent}"
        );
    }
}

/// Send `n` frames of `len` bytes from a client on `conn`, each on a
/// stream of its own, side by side: how many were sent whole, and how many
/// had their streams refused.
async fn send_requests(conn: &quinn::Connection, n: usize, len: usize) -> (usize, usize) {
    let frame = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, &vec![7u8; len]).unwrap();
    let mut writers = Vec::new();
    for _ in 0..n {
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        let frame = frame.clone();
        writers.push(tokio::spawn(async move {
            // Refused, the write is stopped and the answer's half reset;
            // the connection stays.
            let stopped = send.stopped();
            let written = tokio::select! {
                written = send.write_all(&frame) => written.is_ok(),
                _ = stopped => false,
            };
            let _ = send.finish();
            match recv.read_to_end(16).await {
                Ok(_) => true,
                Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(_))) => false,
                Err(e) => panic!("{e:?} after {written:?}"),
            }
        }));
    }
    let mut whole = 0;
    for w in writers {
        whole += usize::from(w.await.unwrap());
    }
    (whole, n - whole)
}

/// Take every request `t` emits, ending each one's stream unanswered,
/// until `stop`: how many, failing on a close.
async fn take_requests(t: &mut Transport, stop: Arc<tokio::sync::Notify>, len: usize) -> usize {
    let mut taken = 0;
    loop {
        let event = tokio::select! {
            event = t.next_event() => event,
            () = stop.notified() => return taken,
        };
        match event {
            Some(TransportEvent::ApiRequest {
                frame, responder, ..
            }) => {
                assert_eq!(frame.payload.len(), len);
                responder.finish().unwrap();
                taken += 1;
            }
            other => panic!("after {taken} requests: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_with_a_small_window_sends_many_large_requests() {
    // A client's window may be the least there is, 256 KiB, one stream's
    // worth. Its large requests then arrive one at a time, the others
    // waiting unread in a window widened for them, 60 times its own
    // (task-d171). QUIC tells of new credit in steps of an eighth of the
    // whole window, so the widening has to leave more than that step.
    const LEN: usize = 900 * 1024;
    const REQUESTS: usize = 60;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut l = limits();
    l.frame_timeout = Duration::from_secs(10);
    l.lanes[Lane::Unary.index()].receive_window = 256 * 1024;
    let mut node = bind_with(&f, 0, l);
    let (_client, conn, _control) = negotiated_on(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut node,
        PeerRole::Client,
        Lane::Unary,
        &[],
    )
    .await;
    assert_eq!(node.receive_windows(), 256 * 1024);
    let stop = Arc::new(tokio::sync::Notify::new());
    let (sent, taken) = tokio::join!(
        async {
            let sent = send_requests(&conn, REQUESTS, LEN).await;
            stop.notify_one();
            sent
        },
        take_requests(&mut node, stop.clone(), LEN)
    );
    assert_eq!((sent, taken), ((REQUESTS, 0), REQUESTS));
    assert_eq!(node.peer_traffic().refused_no_room, 0);
    // What was widened is given back as it is read, but for what the last
    // read narrowed it by.
    let left = node.receive_windows();
    assert!(left <= (256 + 16) * 1024, "{left} still held");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clients_frame_with_no_window_to_wait_in_is_refused_and_the_rest_go_on() {
    // The sum of the windows is a bound (task-d171). Large requests that
    // would need it passed to wait are refused, each by its own stream,
    // and at once rather than at the frame deadline; the connection and
    // the requests with room go on.
    const LEN: usize = 900 * 1024;
    const REQUESTS: usize = 20;
    const WINDOWS: u64 = 2 * 1024 * 1024;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut l = limits();
    l.max_connections = 4;
    l.budget.window_bytes = WINDOWS;
    let mut node = bind_with(&f, 0, l);
    let (_client, conn, _control) = negotiated_on(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut node,
        PeerRole::Client,
        Lane::Unary,
        &[],
    )
    .await;
    let stop = Arc::new(tokio::sync::Notify::new());
    let started = std::time::Instant::now();
    let (((whole, refused), again), taken) = tokio::join!(
        async {
            let first = send_requests(&conn, REQUESTS, LEN).await;
            assert!(started.elapsed() < Duration::from_secs(2), "refused late");
            // One alone has a turn at once.
            let again = send_requests(&conn, 1, LEN).await;
            stop.notify_one();
            (first, again)
        },
        take_requests(&mut node, stop.clone(), LEN)
    );
    assert!(whole >= 2 && refused > 0, "{whole} sent, {refused} refused");
    assert_eq!(again, (1, 0));
    assert_eq!(taken, whole + 1);
    assert_eq!(node.peer_traffic().refused_no_room, refused as u64);
    assert!(node.receive_windows() <= WINDOWS);
}

#[tokio::test(flavor = "multi_thread")]
async fn windows_too_small_for_every_connection_are_refused_at_bind() {
    // Clients alone would take the sum past its bound (#470 review).
    let f = fixture(&[PeerRole::Voter]);
    let mut l = limits();
    l.budget.window_bytes = 1024 * 1024;
    let bind = |l| {
        let local = f.ids[0].local(&f.ca, CLUSTER, DOMAIN, vec![1, 2]);
        Transport::bind("127.0.0.1:0".parse().unwrap(), local, f.binder.clone(), l)
    };
    match bind(l) {
        Err(TransportError::WindowsTooSmall { bytes, connections }) => {
            assert_eq!((bytes, connections), (1024 * 1024, 256));
        }
        Err(e) => panic!("{e:?}"),
        Ok(_) => panic!("bound"),
    }
    l.max_connections = 16;
    assert!(bind(l).is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_share_the_windows_and_a_closed_ones_goes_to_the_rest() {
    const WINDOWS: u64 = 32 * 1024 * 1024;
    const CLIENTS: usize = 7;
    let lane = LaneLimits::UNARY.receive_window;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut l = limits();
    l.max_connections = 8;
    l.budget.window_bytes = WINDOWS;
    let mut node = bind_with(&f, 0, l);
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(
            negotiated_on(
                &f,
                &f.ids[1],
                ALPN_API,
                &mut node,
                PeerRole::Client,
                Lane::Unary,
                &[],
            )
            .await,
        );
        assert!(node.receive_windows() <= WINDOWS);
    }
    assert!(node.receive_windows() < CLIENTS as u64 * lane);
    // All but the last go, one at a time, and it ends with its lane's.
    let last = clients.pop().unwrap();
    for (_, conn, _) in &clients {
        conn.close(0u32.into(), b"");
        assert!(matches!(
            event(&mut node).await,
            TransportEvent::Closed { .. }
        ));
    }
    let started = std::time::Instant::now();
    while node.connections() > 1 {
        assert!(started.elapsed() < Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // What is left above the least is offered a quarter at a time.
    assert!(
        node.receive_windows() >= 4 * 1024 * 1024 && node.receive_windows() <= lane,
        "the last client has {}",
        node.receive_windows()
    );
    drop(last);
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_waiting_for_budget_go_with_their_connection() {
    // A frame waits for the receive budget once it is whole (task-d171),
    // so a peer that sends, closes and dials again could leave more of
    // them behind each time while the runtime is busy. They end with the
    // connection, as frames not yet read do.
    const LEN: usize = 400 * 1024;
    let f = fixture(&[PeerRole::Voter, PeerRole::Voter]);
    let mut l = limits();
    l.budget.receive_bytes = 1024 * 1024;
    l.budget.control_reserve = 0;
    let mut acceptor = bind_with(&f, 0, l);
    let (_client, conn, _control) = raw_peer(&f, &mut acceptor, false).await;
    let frame = evidence_frame(&vec![7u8; LEN]).unwrap();
    for _ in 0..8 {
        let mut uni = conn.open_uni().await.unwrap();
        uni.write_all(&frame).await.unwrap();
        uni.finish().unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(acceptor.receive_budget().0, 2 * (LEN + HEADER_LEN));
    conn.close(0u32.into(), b"");
    // The close is there before the runtime takes anything.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut frames = 0;
    let mut closed = false;
    while let Ok(Some(e)) = timeout(Duration::from_millis(500), acceptor.next_event()).await {
        match e {
            TransportEvent::PeerFrame { .. } => frames += 1,
            TransportEvent::Closed { .. } => closed = true,
            other => panic!("{other:?}"),
        }
        // Long enough for a frame left behind to take what this freed.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(closed);
    assert_eq!(frames, 2, "frames of a closed connection were kept");
    assert_eq!(acceptor.receive_budget().0, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn frames_given_up_while_they_wait_leave_a_window_that_is_used_again() {
    // Frames that wait widen a client's window, here to many times its
    // own, and QUIC keeps back up to an eighth of that before it tells of
    // new credit, which can be more than the window itself has. When they
    // are all given up at once, the frame with the turn still ends, and so
    // do the ones after it. The window stays wide until as much was read,
    // and what waits next uses it again: it does not add up
    // (task-d171, #470 review).
    const LEN: usize = 900 * 1024;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut l = limits();
    l.lanes[Lane::Unary.index()].receive_window = 256 * 1024;
    let mut node = bind_with(&f, 0, l);
    let (_client, conn, _control) = negotiated_on(
        &f,
        &f.ids[1],
        ALPN_API,
        &mut node,
        PeerRole::Client,
        Lane::Unary,
        &[],
    )
    .await;
    let frame = encode_frame(KIND_SESSION_BIND, SESSION_BIND_VERSION, &vec![7u8; LEN]).unwrap();
    let mut widest = 0;
    for round in 0..3 {
        let (mut first, _answer) = conn.open_bi().await.unwrap();
        first.write_all(&frame[..LEN / 2]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut others = Vec::new();
        for _ in 0..50 {
            let (mut send, recv) = conn.open_bi().await.unwrap();
            // As much as each may hold unread, or as there is credit for.
            let _ = timeout(Duration::from_millis(5), send.write_all(&frame)).await;
            others.push((send, recv));
        }
        let wide = node.receive_windows();
        assert!(wide > 8 * 1024 * 1024, "widened to {wide} only");
        if round == 0 {
            widest = wide;
        }
        assert!(wide <= widest + 1024 * 1024, "{widest}, then {wide}");
        for (send, _) in &mut others {
            send.reset(0u32.into()).unwrap();
        }
        drop(others);
        first.write_all(&frame[LEN / 2..]).await.unwrap();
        first.finish().unwrap();
        match event(&mut node).await {
            TransportEvent::ApiRequest { frame, .. } => assert_eq!(frame.payload.len(), LEN),
            other => panic!("round {round}: {other:?}"),
        }
    }
    // Read as much, and it has its own window again.
    let stop = Arc::new(tokio::sync::Notify::new());
    let (sent, _) = tokio::join!(
        async {
            let sent = send_requests(&conn, 40, LEN).await;
            stop.notify_one();
            sent
        },
        take_requests(&mut node, stop.clone(), LEN)
    );
    assert_eq!(sent, (40, 0));
    let left = node.receive_windows();
    assert!(left <= (256 + 16) * 1024, "{left} still held");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_question_fails_at_once() {
    // The caller's side of a refusal (task-d171): each question a node has
    // no window for ends with its stream, well before the caller's own
    // deadline, and the others are answered.
    const QUESTIONS: usize = 24;
    let f = fixture(&[PeerRole::Voter, PeerRole::Client]);
    let mut l = limits();
    l.max_connections = 4;
    l.budget.window_bytes = 2 * 1024 * 1024;
    let mut node = bind_with(&f, 0, l);
    let caller = bind(&f, 1);
    let connection = asked_on(&f, &caller, &node).await;
    drained(&mut node).await;
    let question = encode_frame(
        KIND_SESSION_BIND,
        SESSION_BIND_VERSION,
        &vec![7u8; 900 * 1024],
    )
    .unwrap();
    let answer = encode_frame(KIND_SESSION_BIND_ACK, SESSION_BIND_VERSION, b"a").unwrap();
    let node = tokio::spawn(async move {
        while let Some(event) = node.next_event().await {
            match event {
                TransportEvent::ApiRequest { responder, .. } => {
                    responder.respond(answer.clone()).await.unwrap();
                }
                other => panic!("{other:?}"),
            }
        }
    });
    let started = std::time::Instant::now();
    let caller = Arc::new(caller);
    let asked: Vec<_> = (0..QUESTIONS)
        .map(|_| {
            let (caller, question) = (caller.clone(), question.clone());
            tokio::spawn(async move {
                caller
                    .request(connection, question, Duration::from_secs(20))
                    .await
            })
        })
        .collect();
    let (mut answered, mut refused) = (0, 0);
    for asked in asked {
        match asked.await.unwrap() {
            Ok(_) => answered += 1,
            Err(coord_transport::RequestError::Stream(_)) => refused += 1,
            Err(e) => panic!("{e:?}"),
        }
    }
    assert!(answered >= 2 && refused > 0, "{answered} and {refused}");
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "refused after {took:?}");
    assert!(!node.is_finished(), "the connection was closed");
    node.abort();
}
