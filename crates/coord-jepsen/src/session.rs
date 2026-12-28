//! One bound session on one voter's frontend, and the SDK deciding what
//! each answer means (design Sections 6.5, 19.4).
//!
//! The shape is the benchmark caller's (`coord-wan-bench`), with the
//! three things a Jepsen client needs and a load generator does not:
//!
//! * **It is reachable across hosts.** The endpoint binds the
//!   unspecified address of the frontend's family, and the frontend may
//!   be a DNS name; the caller binds loopback and parses IP literals.
//! * **It resolves.** An answer that did not arrive is not given up: the
//!   invocation is asked about by identity (`ResolveRequest`), on a new
//!   connection bound to the same session when the old one is gone,
//!   until the domain says what it came to or the operation's budget is
//!   spent. Only then is the outcome unknown. A client that gave up at
//!   the first lost answer would hand a checker an `info` for every
//!   operation that was merely slow.
//! * **It returns results.** The established response is decoded, so a
//!   read has a value and a transaction a branch.
//!
//! Credentials are the harness fixture's, as the caller's are: a service
//! token minted from the run directory's signing key and a client
//! certificate issued from its test authority. A session is one token,
//! and a rebind presents the same token, so it keeps the session and
//! every invocation of it stays resolvable.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use coord_harness::domain::Provisioned;
use coord_harness::issuer::Minter;
use coord_sdk::{Client, Completion, Outcome, RetryError, SdkAction, StaticProvider};
use coord_state::Response;
use coord_types::ids::{
    ClientInstanceId, ClusterId, DomainId, KvRevision, NamespaceId, ReplicaId, ReplicaIncarnation,
    SessionId,
};
use coord_types::logical_v1::LogicalRequest;
use coord_types::wire_v1::{BoundedBytes, EventV1, MessageV1, PeerRole, WatchOpenV1, decode};

use crate::ops::Answer;

/// Timing of one session.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// How long one attempt (a send or a resolution) waits for its answer.
    pub attempt: Duration,
    /// How long one operation may take in all, attempts and reconnects
    /// included, before its outcome is reported unknown.
    pub budget: Duration,
    /// How long a dial and bind may take.
    pub connect: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            attempt: Duration::from_secs(2),
            budget: Duration::from_secs(10),
            connect: Duration::from_secs(10),
        }
    }
}

/// Why a session could not be opened.
#[derive(Debug)]
pub struct OpenError(pub String);

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for OpenError {}

fn material(what: &str, e: impl std::fmt::Debug) -> OpenError {
    OpenError(format!("{what}: {e:?}"))
}

/// Everything needed to dial and bind, kept for reconnects.
struct Target {
    address: SocketAddr,
    server_name: String,
    replica: ReplicaId,
}

/// A bound session.
pub struct Session {
    transport: coord_transport::Transport,
    connection: Option<coord_transport::ConnectionId>,
    client: Client<StaticProvider>,
    target: Target,
    timing: Timing,
    started: Instant,
    /// The namespace the provisioned grant authorizes.
    pub namespace: NamespaceId,
    /// The session this client's credential names.
    pub session: SessionId,
    /// Connections opened, the first included.
    pub connects: u64,
    /// What this session's operations met, cumulative.
    pub stats: Stats,
    /// Watches opened, which names each on its connection.
    watches: u64,
}

/// What one watch delivered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Watched {
    /// The last revision it said it was complete through: a whole batch's,
    /// a progress notification's, or the one its close names. The revision
    /// before its start when it said nothing.
    pub through: u64,
    /// Each complete revision's events, in the order they came.
    pub batches: Vec<(u64, Vec<EventV1>)>,
    /// Why it ended before its time was up, or `None`: the close's reason,
    /// `lost`, or `violation: ` and what a watch may not send.
    pub closed: Option<String>,
}

/// A watch being read, message by message.
///
/// What a message says about the revisions before it is checked as it
/// arrives. [`Watched`] keeps only where the watch got to, from which
/// nobody could tell afterwards that a batch came after the watch had said
/// it was complete past it.
struct Following {
    watch_id: u64,
    watched: Watched,
    /// The revision under way, and its events so far.
    part: Option<(u64, Vec<EventV1>)>,
}

impl Following {
    fn new(watch_id: u64, from: KvRevision) -> Self {
        Following {
            watch_id,
            watched: Watched {
                through: from.get().saturating_sub(1),
                ..Watched::default()
            },
            part: None,
        }
    }

    /// Take the next message. The watch is over once `watched` says why it
    /// closed.
    fn take<E: core::fmt::Debug>(&mut self, message: Result<MessageV1, E>) {
        let through = self.watched.through;
        let wrong = match message {
            Ok(MessageV1::WatchEvents(e)) if e.watch_id == self.watch_id => {
                let revision = e.revision.get();
                match &self.part {
                    Some((at, _)) if *at != revision => {
                        Some(format!("revision {revision} came inside revision {at}"))
                    }
                    None if revision <= through => Some(format!(
                        "revision {revision} came after it was complete through {through}"
                    )),
                    _ => {
                        let (_, events) = self.part.get_or_insert_with(|| (revision, Vec::new()));
                        events.extend(e.events.into_inner());
                        if e.complete {
                            self.watched.through = revision;
                            self.watched.batches.extend(self.part.take());
                        }
                        None
                    }
                }
            }
            Ok(MessageV1::WatchProgress(p)) if p.watch_id == self.watch_id => {
                let revision = p.revision.get();
                match &self.part {
                    Some((at, _)) => Some(format!("progress {revision} came inside revision {at}")),
                    None if revision < through => Some(format!(
                        "progress {revision} came after it was complete through {through}"
                    )),
                    None => {
                        self.watched.through = revision;
                        None
                    }
                }
            }
            Ok(MessageV1::WatchClose(c)) if c.watch_id == self.watch_id => {
                let last = c.last_complete_revision.map(KvRevision::get);
                match (&self.part, last) {
                    (_, Some(last)) if last < through => Some(format!(
                        "its close named {last} after it was complete through {through}"
                    )),
                    (Some((at, _)), Some(last)) if last >= *at => {
                        Some(format!("its close named {last} inside revision {at}"))
                    }
                    _ => {
                        self.watched.through = last.unwrap_or(through);
                        self.watched.closed = Some(format!("{:?}", c.reason).to_lowercase());
                        None
                    }
                }
            }
            other => Some(format!("the watch was sent {other:?}")),
        };
        if let Some(wrong) = wrong {
            self.watched.closed = Some(format!("violation: {wrong}"));
        }
    }
}

/// What a session's operations met, cumulative since it opened: where an
/// operation's time went once its answer did not arrive within one
/// attempt (the SDK's deadline), so that the shim asked by identity. Under
/// loss this splits a slow operation into one that had committed (its
/// answer lost or late) and one the endpoint never knew (its submission
/// lost, or never admitted).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Operations submitted.
    pub ops: u64,
    /// Of them, those whose answer did not arrive within one attempt.
    pub timed_out: u64,
    /// Of those, established after all: committed, the answer late or lost.
    pub late_established: u64,
    /// Of those, answered `Unknown` by identity: the endpoint did not
    /// know the command, so its submission never got in.
    pub late_unknown: u64,
    /// Of those, still unknown at the operation's deadline.
    pub late_gave_up: u64,
    /// Of those, ended another way: refused, withheld or retired.
    pub late_other: u64,
    /// Resolutions sent: one `ResolveRequest` each.
    pub resolves: u64,
    /// Milliseconds from each such operation's first missed attempt to its
    /// end, summed.
    pub late_ms: u64,
}

impl Stats {
    /// The line the shim writes to its log at the end of its input:
    /// `coord-jepsen stats` and `key=value` pairs.
    pub fn line(&self) -> String {
        format!(
            "coord-jepsen stats ops={} timed_out={} late_established={} late_unknown={} \
             late_gave_up={} late_other={} resolves={} late_ms={}",
            self.ops,
            self.timed_out,
            self.late_established,
            self.late_unknown,
            self.late_gave_up,
            self.late_other,
            self.resolves,
            self.late_ms
        )
    }

    fn settle(&mut self, answer: &Answer, missed: Option<Instant>) {
        if matches!(answer, Answer::NotSubmitted(_)) && missed.is_none() {
            return;
        }
        self.ops += 1;
        let Some(at) = missed else { return };
        self.timed_out += 1;
        self.late_ms += u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX);
        match answer {
            Answer::Established(_) => self.late_established += 1,
            Answer::Unknown(why) if why == "resolved-unknown" => self.late_unknown += 1,
            Answer::Unknown(_) => self.late_gave_up += 1,
            Answer::NotSubmitted(_) => self.late_other += 1,
        }
    }
}

pub(crate) fn parse_id(hex: &str) -> Result<[u8; 16], OpenError> {
    if hex.len() != 32 {
        return Err(OpenError(format!("`{hex}` is not a 16-byte identifier")));
    }
    let mut out = [0u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
            .map_err(|_| OpenError(format!("`{hex}` is not hexadecimal")))?;
    }
    Ok(out)
}

/// Resolve `host:port`, IP literal or DNS name.
async fn resolve(address: &str, by: Instant) -> Result<SocketAddr, OpenError> {
    tokio::time::timeout(
        by.saturating_duration_since(Instant::now()),
        tokio::net::lookup_host(address),
    )
    .await
    .map_err(|_| OpenError(format!("resolving `{address}` timed out")))?
    .map_err(|e| material("frontend address", e))?
    .next()
    .ok_or_else(|| OpenError(format!("`{address}` resolves to nothing")))
}

/// Sessions this process has opened. Each counts its requests from one, so
/// each is a client instance of its own, also when it opens a session that
/// this process had open before.
static OPENED: AtomicU32 = AtomicU32::new(0);

impl Session {
    /// Dial voter `voter` (zero-based) of the domain provisioned in `dir`
    /// and bind a fresh session on it. `instance` distinguishes this
    /// client's certificate and instance from others of the same run.
    ///
    /// One process opens one session this way. The harness minter names
    /// its sessions by process and by its own count, so two minters in
    /// one process would mint the same session twice; a process that
    /// opens several sessions shares one minter through
    /// [`Session::open_minted`].
    pub async fn open(
        dir: &Path,
        voter: usize,
        instance: u16,
        timing: Timing,
    ) -> Result<Session, OpenError> {
        let provisioned = Provisioned::read(dir).map_err(|e| material("harness.json", e))?;
        let minter = Minter::of(&provisioned).map_err(|e| material("issuer", e))?;
        Session::open_minted(&provisioned, &minter, voter, instance, timing).await
    }

    /// [`Session::open`], with the provisioned domain already read and a
    /// minter shared by every session of this process.
    pub async fn open_minted(
        provisioned: &Provisioned,
        minter: &Minter,
        voter: usize,
        instance: u16,
        timing: Timing,
    ) -> Result<Session, OpenError> {
        let (token, session) = minter
            .mint_token()
            .ok_or_else(|| OpenError("the harness could not sign a token".into()))?;
        let session = SessionId(session);
        Session::open_with(provisioned, token, session, voter, instance, timing).await
    }

    /// [`Session::open_minted`], with the credential `token` of `session`.
    pub async fn open_with(
        provisioned: &Provisioned,
        token: String,
        session: SessionId,
        voter: usize,
        instance: u16,
        timing: Timing,
    ) -> Result<Session, OpenError> {
        // One deadline for the whole opening: the lookup, the dial and
        // the bind.
        let by = Instant::now() + timing.connect;
        let node = provisioned
            .voters
            .get(voter)
            .ok_or_else(|| OpenError(format!("the domain has no voter {}", voter + 1)))?;
        let cluster = ClusterId(parse_id(&provisioned.cluster)?);
        let domain = DomainId(parse_id(&provisioned.domain)?);
        let namespace = NamespaceId(parse_id(&provisioned.namespace)?);
        let target = Target {
            address: resolve(&node.api, by).await?,
            server_name: provisioned.server_name.clone(),
            replica: ReplicaId(parse_id(&node.node)?),
        };

        let issued = coord_harness::domain::issue_caller(
            &authority(provisioned)?,
            cluster,
            domain,
            instance,
        );
        let chain = vec![rustls_pki_types::CertificateDer::from(
            issued.certificate.der().to_vec(),
        )];
        let key = rustls_pki_types::PrivateKeyDer::Pkcs8(issued.key.serialize_der().into());
        let roots = load_roots(&provisioned.trust_bundle)?;
        let manifest = coord_harness::domain::verified_genesis(&provisioned.manifest)
            .map_err(|e| material("genesis", e))?;
        let membership = coord_membership::membership::Membership::from_genesis(&manifest)
            .map_err(|e| material("membership", e))?;
        let identity = coord_transport::LocalIdentity {
            cluster,
            domain,
            chain,
            key,
            roots: Arc::new(roots),
            capabilities: coord_transport::role_lanes(PeerRole::Client)
                .iter()
                .map(|lane| lane.capability())
                .collect(),
            api_client: None,
            serves: Some(coord_transport::Class::Api),
            replica: None,
        };
        let local: SocketAddr = if target.address.is_ipv4() {
            "0.0.0.0:0".parse().expect("unspecified")
        } else {
            "[::]:0".parse().expect("unspecified")
        };
        let transport = coord_transport::Transport::bind(
            local,
            identity,
            Arc::new(coord_membership::binder::PeerBinder::new(membership)),
            coord_transport::Limits::default(),
        )
        .map_err(|e| material("endpoint", e))?;

        let mut instance_id = [0u8; 16];
        instance_id[..2].copy_from_slice(&instance.to_be_bytes());
        instance_id[2..6].copy_from_slice(&OPENED.fetch_add(1, Ordering::Relaxed).to_be_bytes());
        instance_id[6..].copy_from_slice(&session.0[..10]);
        let client = Client::new(
            coord_sdk::ClientConfig::default(),
            coord_sdk::ClientInstance::new(cluster, domain, session, ClientInstanceId(instance_id)),
            StaticProvider::new(coord_sdk::Credential::new(token.into_bytes(), u64::MAX)),
        );
        let mut this = Session {
            transport,
            connection: None,
            client,
            target,
            timing,
            started: Instant::now(),
            namespace,
            session,
            connects: 0,
            stats: Stats::default(),
            watches: 0,
        };
        // A voter whose policy is not yet confirmed fresh refuses a bind
        // as unavailable (#320): "not yet", not "no". So the opening
        // dials and binds again, as a request's reconnect does, until
        // its deadline. A credential refused for itself won't bind later.
        let mut why: Option<String> = None;
        loop {
            match this.connect(by).await {
                Ok(()) => return Ok(this),
                Err(e) if e.contains(coord_transport::BIND_REFUSED) => return Err(OpenError(e)),
                Err(e) => {
                    let left = by.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        // The last attempt was cut short: the one before
                        // says more.
                        return Err(OpenError(why.unwrap_or(e)));
                    }
                    why = Some(e);
                    tokio::time::sleep(Duration::from_millis(250).min(left)).await;
                }
            }
        }
    }

    /// The sequences of this session whose identities are retired: a
    /// contiguous prefix, the floor the session acknowledges.
    pub fn retired_through(&self) -> u64 {
        self.client.retired_through()
    }

    /// The SDK's clock: milliseconds since the session opened.
    fn now(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Discard the transport's queued events. The session reads nothing
    /// from them (answers come back on their own streams), but the
    /// transport waits for room to queue each connection's `Connected`
    /// and `Closed`, the dial included: left to fill (1,024 a lane,
    /// about 512 reconnects), the queue would stall every later dial
    /// until it timed out. Taken before each dial and on each pass of a
    /// request; only what is already queued, so this never waits.
    async fn drain_events(&mut self) {
        while self.transport.has_event() {
            if self.transport.next_event().await.is_none() {
                break;
            }
        }
    }

    /// Dial the frontend and bind this session's credential on it, both
    /// by `by`. The SDK re-sends whatever it had in flight once the
    /// binding holds.
    async fn connect(&mut self, by: Instant) -> Result<(), String> {
        self.drain_events().await;
        let connection = tokio::time::timeout(
            by.saturating_duration_since(Instant::now()),
            self.transport.connect(
                self.target.address,
                &self.target.server_name,
                PeerRole::Client,
                None,
                coord_transport::Lane::Unary,
                coord_transport::BoundIdentity {
                    role: PeerRole::Voter,
                    replica: Some(self.target.replica),
                    incarnation: Some(ReplicaIncarnation::new(1).expect("one is positive")),
                    collector_of: None,
                    capabilities: Vec::new(),
                },
            ),
        )
        .await
        .map_err(|_| "dial timed out".to_string())?
        .map_err(|e| format!("dial: {e:?}"))?;
        self.connects += 1;
        let sdk = coord_sdk::ConnectionId(connection.0);
        let now = self.now();
        self.client
            .connect(now, sdk)
            .map_err(|e| format!("connect: {e:?}"))?;
        let actions = self.client.take_actions();
        let Some(credential) = actions.iter().find_map(|a| match a {
            SdkAction::Bind { credential, .. } => Some(credential.clone()),
            _ => None,
        }) else {
            return Err(format!("the client did not ask to bind: {actions:?}"));
        };
        let bound = async {
            let frame = coord_session::bind_frame(credential.present())
                .map_err(|e| format!("bind frame: {e:?}"))?;
            let answer = self
                .transport
                .request(
                    connection,
                    frame,
                    by.saturating_duration_since(Instant::now()),
                )
                .await
                .map_err(|e| format!("bind: {e:?}"))?;
            coord_session::decode_bind_ack(&answer).map_err(|e| format!("bind ack: {e:?}"))
        }
        .await;
        match bound {
            Ok(_) => {
                self.connection = Some(connection);
                self.client.bound(self.now(), sdk);
                Ok(())
            }
            Err(e) => {
                self.client.binding_rejected(sdk);
                self.transport.disconnect(
                    connection,
                    coord_transport::CloseCode::Shutdown,
                    "unbound",
                );
                Err(e)
            }
        }
    }

    /// Whether this session has a connection it is bound on, as far as its
    /// last operation could tell.
    pub const fn connected(&self) -> bool {
        self.connection.is_some()
    }

    /// Drop the current connection: the SDK re-queues what it had on it.
    fn lost(&mut self) {
        if let Some(connection) = self.connection.take() {
            self.transport
                .disconnect(connection, coord_transport::CloseCode::Shutdown, "lost");
            let now = self.now();
            self.client
                .on_connection_lost(now, coord_sdk::ConnectionId(connection.0));
        }
    }

    /// Carry `request` to an answer: established, refused before
    /// submission, or unknown once the budget is spent.
    ///
    /// An unknown outcome keeps its identity bound, but no later session
    /// is of the same instance to resolve it; the caller reports it
    /// `info`.
    pub async fn execute(&mut self, request: &LogicalRequest) -> Answer {
        let deadline = self.deadline();
        self.carry(request, false, deadline).await
    }

    /// [`Session::execute`] within a deadline the caller already holds,
    /// so the phases of one operation share its budget. A deadline
    /// already past submits nothing.
    pub async fn execute_by(&mut self, request: &LogicalRequest, deadline: Instant) -> Answer {
        self.carry(request, false, deadline).await
    }

    /// [`Session::execute`] for a request that only reads, whose caller
    /// reports an unknown outcome as `fail` and never asks about it
    /// again.
    ///
    /// Its identity is retired instead of kept. The session's
    /// acknowledged floor is a contiguous prefix, so one kept identity
    /// holds the floor where it is, and a window of requests later every
    /// request of the session is refused `RetryOutOfWindow`: a process
    /// whose read once timed out would fail everything after. A read has
    /// no effect to resolve, so giving its retained result up loses
    /// nothing.
    pub async fn execute_read(&mut self, request: &LogicalRequest) -> Answer {
        let deadline = self.deadline();
        self.carry(request, true, deadline).await
    }

    /// [`Session::execute_read`] within a deadline the caller already
    /// holds.
    pub async fn execute_read_by(&mut self, request: &LogicalRequest, deadline: Instant) -> Answer {
        self.carry(request, true, deadline).await
    }

    /// Watch the keys from `start` to `end` from revision `from`, asking
    /// for progress, until `time` has passed or the watch closes. An error
    /// is a watch that could not be opened within the operation's budget.
    pub async fn watch(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
        from: KvRevision,
        time: Duration,
    ) -> Result<Watched, String> {
        let deadline = self.deadline();
        self.drain_events().await;
        let connection = loop {
            if let Some(connection) = self.connection {
                break connection;
            }
            let by = deadline.min(Instant::now() + self.timing.connect);
            if let Err(e) = self.connect(by).await {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(e);
                }
                tokio::time::sleep(Duration::from_millis(250).min(left)).await;
            }
        };
        self.watches += 1;
        let watch_id = self.watches;
        let open = MessageV1::WatchOpen(WatchOpenV1 {
            watch_id,
            namespace: self.namespace,
            key: BoundedBytes::new(start).map_err(|e| format!("watch key: {e:?}"))?,
            range_end: Some(BoundedBytes::new(end).map_err(|e| format!("watch end: {e:?}"))?),
            start_revision: Some(from),
            prev_kv: false,
            progress_notify: true,
        })
        .encode()
        .map_err(|e| format!("watch open: {e:?}"))?;
        let until = Instant::now() + time;
        let mut subscription = match self
            .transport
            .subscribe(connection, open, self.timing.attempt)
            .await
        {
            Ok(subscription) => subscription,
            Err(e) => {
                self.lost();
                return Err(format!("watch open: {e:?}"));
            }
        };
        let mut following = Following::new(watch_id, from);
        loop {
            let left = until.saturating_duration_since(Instant::now());
            let frame = match subscription.next(left).await {
                Ok(Some(frame)) => frame,
                Err(coord_transport::RequestError::Timeout) => return Ok(following.watched),
                ended => {
                    if ended.is_err() {
                        self.lost();
                    }
                    following.watched.closed = Some("lost".into());
                    return Ok(following.watched);
                }
            };
            following.take(decode(&frame));
            if following.watched.closed.is_some() {
                return Ok(following.watched);
            }
        }
    }

    /// The deadline of an operation starting now: one budget for all of
    /// it, attempts, reconnects and every phase included.
    pub fn deadline(&self) -> Instant {
        Instant::now() + self.timing.budget
    }

    /// Give up on `id` whose outcome is not known: retire its identity
    /// (`retire`) or keep it bound for a later resolution.
    fn give_up(&mut self, id: coord_sdk::RequestId, retire: bool) {
        if retire {
            self.client.abandon(id);
        } else {
            self.client.forget(id);
        }
    }

    async fn carry(
        &mut self,
        request: &LogicalRequest,
        retire_unknown: bool,
        deadline: Instant,
    ) -> Answer {
        let mut missed = None;
        let answer = self
            .carry_counted(request, retire_unknown, deadline, &mut missed)
            .await;
        self.stats.settle(&answer, missed);
        answer
    }

    /// [`Session::carry`], noting in `missed` when an attempt first went
    /// unanswered.
    async fn carry_counted(
        &mut self,
        request: &LogicalRequest,
        retire_unknown: bool,
        deadline: Instant,
        missed: &mut Option<Instant>,
    ) -> Answer {
        if Instant::now() >= deadline {
            // An earlier phase spent the operation's budget: submitting
            // now could only leave an effect the caller cannot wait for.
            return Answer::NotSubmitted("not-submitted: budget spent".into());
        }
        let attempt_ms = u32::try_from(self.timing.attempt.as_millis()).unwrap_or(u32::MAX);
        let id = match self.client.submit(self.now(), request, attempt_ms) {
            Ok(id) => id,
            Err(e) => return Answer::NotSubmitted(format!("not-submitted: {e:?}")),
        };
        let mut last = String::from("no-answer");
        loop {
            self.drain_events().await;
            if let Some(answer) = self.finished(id, retire_unknown) {
                return answer;
            }
            if Instant::now() >= deadline {
                // Nothing about it is claimed here beyond "not known".
                self.give_up(id, retire_unknown);
                return Answer::Unknown(last);
            }
            if self.connection.is_none() {
                // A reconnect and its pause spend the operation's budget,
                // not their own.
                let by = deadline.min(Instant::now() + self.timing.connect);
                if let Err(e) = self.connect(by).await {
                    last = e;
                    let left = deadline.saturating_duration_since(Instant::now());
                    tokio::time::sleep(Duration::from_millis(250).min(left)).await;
                }
                continue;
            }
            let actions = self.client.take_actions();
            let mut sent = false;
            for action in actions {
                let (connection, frame, resolving) = match action {
                    SdkAction::Send {
                        connection, frame, ..
                    } => (connection, frame, false),
                    SdkAction::Resolve {
                        connection, frame, ..
                    } => (connection, frame, true),
                    // A reset stream is released when its request future
                    // is dropped, which has already happened.
                    SdkAction::Reset { .. } | SdkAction::Bind { .. } => continue,
                };
                sent = true;
                if resolving {
                    self.stats.resolves += 1;
                }
                let left = deadline.saturating_duration_since(Instant::now());
                let wait = self.timing.attempt.min(left).max(Duration::from_millis(1));
                let transport = coord_transport::ConnectionId(connection.0);
                match self.transport.request(transport, frame, wait).await {
                    Ok(answer) => {
                        let bytes = match coord_types::wire_v1::encode_frame(
                            answer.kind,
                            answer.version,
                            &answer.payload,
                        ) {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                last = format!("unframeable: {e:?}");
                                self.lost();
                                break;
                            }
                        };
                        if let Err(e) = self.client.on_frame(self.now(), connection, &bytes) {
                            last = format!("undecodable: {e:?}");
                            self.lost();
                            break;
                        }
                        if matches!(
                            self.client.state(id),
                            Some(coord_sdk::RequestState::Unknown)
                        ) {
                            // The frontend is still collecting it.
                            last = "pending".into();
                        }
                    }
                    Err(coord_transport::RequestError::Timeout) if resolving => {
                        // The SDK has no deadline for a resolution: it
                        // waits on its connection until that is lost.
                        // Dropping it returns the request to unknown, to
                        // be resolved again once reconnected.
                        last = "resolve-timeout".into();
                        self.lost();
                        break;
                    }
                    Err(coord_transport::RequestError::Timeout) => {
                        last = "timeout".into();
                        missed.get_or_insert_with(Instant::now);
                        // Past the SDK's own deadline the invocation
                        // becomes unknown and is resolved by identity.
                        self.client.tick(self.now());
                    }
                    Err(e) => {
                        last = format!("{e:?}");
                        self.lost();
                        break;
                    }
                }
            }
            if !sent {
                // Waiting on a backoff or a resolution interval.
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.client.tick(self.now());
            }
        }
    }

    /// The final answer for `id`, if the SDK has one. An unknown
    /// completion is not final: the SDK resolves it.
    fn finished(&mut self, id: coord_sdk::RequestId, retire_unknown: bool) -> Option<Answer> {
        let completions: Vec<Completion> = self.client.take_completions();
        let done = completions
            .into_iter()
            .filter(|c| c.request == id)
            .find(|c| !matches!(c.outcome, Outcome::Unknown));
        let done = match done {
            Some(done) => done,
            // The endpoint answered a resolution with `Unknown`: it has
            // lost the identity, and asking again cannot learn more.
            None if matches!(
                self.client.state(id),
                Some(coord_sdk::RequestState::Done(Outcome::Unknown))
            ) =>
            {
                self.give_up(id, retire_unknown);
                return Some(Answer::Unknown("resolved-unknown".into()));
            }
            None => return None,
        };
        // A completion is final. Retire the identity, so the session's
        // acknowledged floor keeps moving.
        self.client.forget(id);
        Some(answer(done.outcome))
    }
}

/// What a final SDK outcome comes to for Jepsen. `Unknown` is `info` for a
/// write and `fail` for a read: anything that does not rule out execution
/// maps there, never to `NotSubmitted`.
fn answer(outcome: Outcome) -> Answer {
    match outcome {
        Outcome::Established { result, .. } => match postcard::from_bytes::<Response>(&result) {
            Ok(response) => Answer::Established(response),
            Err(e) => Answer::Unknown(format!("undecodable result: {e}")),
        },
        Outcome::Failed(error) => match error {
            RetryError::Malformed => Answer::NotSubmitted("malformed".into()),
            RetryError::RequestTooLarge => Answer::NotSubmitted("request-too-large".into()),
            RetryError::PayloadConflict { .. } => Answer::NotSubmitted("payload-conflict".into()),
            // Refused at the frontend, but a refusal of a disclosure
            // is also `NotAdmitted` and says nothing about whether the
            // command ran; the result bound says it did run.
            other => Answer::Unknown(format!("{other:?}").to_lowercase()),
        },
        // The command executed, but its result is not ours to see: a
        // guarded write may still have had no effect (task-d23).
        Outcome::Withheld => Answer::Unknown("output-withheld".into()),
        // Below the instance's retirement floor: whether it ran is not
        // retrievable (task-d23).
        Outcome::Retired => Answer::Unknown("result-retired".into()),
        Outcome::Unknown => Answer::Unknown("unknown".into()),
    }
}

/// Reopen the run directory's fixture authority.
fn authority(provisioned: &Provisioned) -> Result<coord_harness::pki::Ca, OpenError> {
    let encoded = std::fs::read_to_string(&provisioned.authority_key)
        .map_err(|e| material("authority key", e))?;
    let der = b64url_decode(&encoded)
        .ok_or_else(|| OpenError("the authority key is not base64url".into()))?;
    coord_harness::pki::Ca::reopen(&der)
        .ok_or_else(|| OpenError("the authority key is not usable".into()))
}

fn b64url_decode(text: &str) -> Option<Vec<u8>> {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut bits = 0u32;
    let mut have = 0u32;
    let mut out = Vec::new();
    for byte in text.trim().bytes() {
        let value = A.iter().position(|c| *c == byte)? as u32;
        bits = (bits << 6) | value;
        have += 6;
        if have >= 8 {
            have -= 8;
            out.push((bits >> have) as u8);
        }
    }
    Some(out)
}

fn load_roots(path: &Path) -> Result<rustls::RootCertStore, OpenError> {
    use rustls_pki_types::pem::PemObject;
    let mut roots = rustls::RootCertStore::empty();
    for certificate in rustls_pki_types::CertificateDer::pem_file_iter(path)
        .map_err(|e| material("trust bundle", e))?
    {
        let certificate = certificate.map_err(|e| material("trust bundle", e))?;
        roots
            .add(certificate)
            .map_err(|e| material("trust bundle", e))?;
    }
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::{Verdict, read_verdict, write_verdict};

    /// What a watch from revision 1 is sent, as `(revision, whole)` for
    /// events, and what it is then taken for.
    enum Sent {
        Events(u64, bool),
        Progress(u64),
        Close(Option<u64>),
    }

    fn follow(sent: &[Sent]) -> Watched {
        use coord_types::wire_v1::{
            BoundedVec, WatchCloseReasonV1, WatchCloseV1, WatchEventsV1, WatchProgressV1,
        };
        let revision = |r| KvRevision::new(r).unwrap();
        let mut following = Following::new(7, revision(1));
        for message in sent {
            assert_eq!(following.watched.closed, None, "sent more after it closed");
            following.take(Ok::<_, ()>(match *message {
                Sent::Events(r, complete) => MessageV1::WatchEvents(WatchEventsV1 {
                    watch_id: 7,
                    revision: revision(r),
                    events: BoundedVec::new(Vec::new()).unwrap(),
                    complete,
                }),
                Sent::Progress(r) => MessageV1::WatchProgress(WatchProgressV1 {
                    watch_id: 7,
                    revision: revision(r),
                }),
                Sent::Close(last) => MessageV1::WatchClose(WatchCloseV1 {
                    watch_id: 7,
                    reason: WatchCloseReasonV1::SlowConsumer,
                    last_complete_revision: last.map(revision),
                }),
            }));
        }
        following.watched
    }

    /// Progress is a promise that nothing at or below it is still to come,
    /// so what comes after it is held to it, in either order of the same
    /// messages.
    #[test]
    fn a_watch_is_held_to_the_progress_it_reported() {
        use Sent::{Close, Events, Progress};
        let allowed = |sent: &[Sent], through, batches: &[u64], closed: Option<&str>| {
            let got = follow(sent);
            assert_eq!(got.through, through);
            assert_eq!(got.batches.iter().map(|b| b.0).collect::<Vec<_>>(), batches);
            assert_eq!(got.closed.as_deref(), closed);
        };
        allowed(
            &[Events(1, true), Events(2, true), Progress(2), Progress(4)],
            4,
            &[1, 2],
            None,
        );
        // A revision in several messages, and one cut short by the close.
        allowed(
            &[
                Events(3, false),
                Events(3, true),
                Events(5, false),
                Close(Some(4)),
            ],
            4,
            &[3],
            Some("slowconsumer"),
        );
        allowed(&[Close(None)], 0, &[], Some("slowconsumer"));

        for sent in [
            &[Progress(2), Events(1, true)][..],
            &[Progress(2), Events(2, false)],
            &[Events(2, true), Events(2, true)],
            &[Events(2, true), Progress(1)],
            &[Events(2, false), Progress(2)],
            &[Events(2, false), Events(3, true)],
            &[Events(2, true), Close(Some(1))],
            &[Events(2, false), Close(Some(2))],
        ] {
            let closed = follow(sent).closed.expect("over");
            assert!(closed.starts_with("violation: "), "{closed}");
        }
    }

    /// An operation is counted once; one whose attempt went unanswered is
    /// split by how it ended, and one never submitted is not counted.
    #[test]
    fn stats_split_late_operations_by_their_end() {
        let mut stats = Stats::default();
        let late = Some(Instant::now());
        stats.settle(&Answer::NotSubmitted("budget spent".into()), None);
        stats.settle(&Answer::Unknown("timeout".into()), None);
        stats.settle(&Answer::Unknown("resolved-unknown".into()), late);
        stats.settle(&Answer::Unknown("pending".into()), late);
        stats.settle(&Answer::NotSubmitted("payload-conflict".into()), late);
        assert_eq!(
            (
                stats.ops,
                stats.timed_out,
                stats.late_unknown,
                stats.late_gave_up,
                stats.late_other
            ),
            (4, 3, 1, 1, 1)
        );
        assert!(
            stats
                .line()
                .starts_with("coord-jepsen stats ops=4 timed_out=3 late_established=0 ")
        );
    }

    /// A command that executed with its result withheld, or whose result
    /// was retired, is never reported as having had no effect.
    #[test]
    fn withheld_and_retired_are_unknown_never_fail_for_a_write() {
        for outcome in [Outcome::Withheld, Outcome::Retired] {
            let got = answer(outcome.clone());
            assert!(
                matches!(got, Answer::Unknown(_)),
                "{outcome:?} gave {got:?}"
            );
            let write = write_verdict(got.clone(), |_| Ok(None));
            assert!(matches!(write, Verdict::Info(_)), "{outcome:?}: {write:?}");
            // A read has no effect either way: it did not complete.
            let read = read_verdict(got, |_| Ok(serde_json::Value::Null));
            assert!(matches!(read, Verdict::Fail(_)), "{outcome:?}: {read:?}");
        }
    }
}
