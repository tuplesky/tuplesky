package client

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	quic "github.com/quic-go/quic-go"
	"github.com/tuplesky/tuplesky/adapters/kine/wire"
)

// ALPNNativeAPI is the native API ALPN the frontend negotiates.
const ALPNNativeAPI = "coord-api/1"

// Client and invocation errors.
var (
	// ErrPayloadConflict: a retry named a sequence bound to another payload.
	ErrPayloadConflict = errors.New("payload conflict")
	// ErrUnknownSequence: a retry named an unallocated sequence.
	ErrUnknownSequence = errors.New("unknown sequence")
	// ErrPoolExhausted: the connection or stream pool is at its cap.
	ErrPoolExhausted = errors.New("pool exhausted")
	// ErrNotConnected: no connection is available.
	ErrNotConnected = errors.New("not connected")
	// ErrUnknownOutcome: the outcome is unknown (timeout, reset, or the
	// endpoint lost the identity); resolve by identity.
	ErrUnknownOutcome = errors.New("unknown outcome")
	// ErrProtocol: a frame the client did not expect.
	ErrProtocol = errors.New("protocol violation")
	// ErrBindRejected: the frontend refused the session binding (the
	// token was not accepted, or the answer was not an acknowledgement).
	ErrBindRejected = errors.New("bind rejected")
	// ErrBindUnavailable: the frontend can't bind now (its copy of the
	// policy may be behind the domain's, or the session isn't decided
	// yet). Nothing refused the token, so it is kept. Bind again, here
	// later or at another frontend.
	ErrBindUnavailable = errors.New("bind unavailable")
	// ErrWatchLost: the watch stream or its connection ended without a
	// close frame; resume from the last complete revision.
	ErrWatchLost = errors.New("watch lost")
	// ErrNegotiationRejected: the frontend did not acknowledge the Hello
	// with the declared lane, so the connection is not usable.
	ErrNegotiationRejected = errors.New("negotiation rejected")
	// ErrSessionConflict: one credential named two sessions, or a
	// configured session was not the one acknowledged. Never a silent
	// identity change.
	ErrSessionConflict = errors.New("session conflict")
)

// Lane is one admitted connection lane (spec/wire-v1.md, task-31): each
// lane is a separate connection declared by its capability in the Hello.
type Lane uint16

// The lanes a Kine collector uses.
const (
	// LaneUnary carries requests and responses.
	LaneUnary Lane = 0x0011
	// LaneWatch carries long-lived event streams.
	LaneWatch Lane = 0x0012
)

// TokenSource supplies the service token presented at binding. A
// *Provider is the production source.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// invalidator is the optional part of a TokenSource that can be told its
// cached credential was refused, so the next binding exchanges a fresh
// one instead of presenting the same rejected token again.
type invalidator interface {
	Invalidate()
}

// Outcome is a request's result.
type Outcome struct {
	// Response is the decoded response, when established.
	Response *wire.Response
	// Unknown is true when the outcome could not be established (timeout,
	// reset, or an Unknown/Pending answer): resolve by identity.
	Unknown bool
	// Pending is true when the endpoint answered Pending: it knows the
	// identity and the outcome is not established yet (resolve again
	// later). Unknown without Pending after a resolution means the
	// endpoint does not know the identity, so the invocation is re-sent.
	Pending bool
}

// PoolLimits bounds the warm pool.
type PoolLimits struct {
	// MaxStreams is the concurrent request streams in flight (default 64).
	MaxStreams int
	// MaxWait bounds how long a call waits for one of them when all are
	// in flight, before it is refused with ErrPoolExhausted (default: the
	// frame timeout).
	MaxWait time.Duration
}

// Config configures a Client.
type Config struct {
	// TLS binds trust and origin: the server certificate is validated
	// against RootCAs and the ServerName; the native API ALPN is offered.
	TLS *tls.Config
	// Tokens supplies the service token presented once per connection in
	// the Bind frame that follows the Hello; nil binds no session (a
	// deployment composition without a frontend session, test only).
	Tokens TokenSource
	// Cluster and Domain identify the origin.
	Cluster [16]byte
	Domain  [16]byte
	// PinnedSession, when set, is the only session this client accepts:
	// an acknowledgement naming another one is refused rather than
	// adopted, so a deployment that pins its session fails closed.
	PinnedSession *[16]byte
	// Limits bounds the pool.
	Limits PoolLimits
	// FrameTimeout bounds one request/response exchange.
	FrameTimeout time.Duration
	// BindingMargin is how long before the acknowledged expiry a binding
	// stops admitting new work, so the client rebinds rather than have
	// the frontend close the connection under it (default 5s).
	BindingMargin time.Duration
	// Clock is the time source (injected for tests).
	Clock func() time.Time
}

// binding is what the frontend acknowledged: the session, how long it
// admits work, the credential that established it (by digest; the token
// itself is never kept) and the rollover epoch.
type binding struct {
	session   [16]byte
	expiresAt time.Time
	// credential identifies the token presented, so the same credential
	// naming two sessions can be told apart from a freshly exchanged one
	// naming a new session.
	credential [32]byte
	// epoch advances once per rollover. Work allocated under an earlier
	// epoch keeps the identity it was allocated under.
	epoch uint64
}

// active reports whether the binding still admits new work at `now`.
func (b *binding) active(now time.Time, margin time.Duration) bool {
	return now.Add(margin).Before(b.expiresAt)
}

// Client is a bounded QUIC client to one frontend.
type Client struct {
	cfg    Config
	dialFn func(ctx context.Context) (*quic.Conn, error)

	mu    sync.Mutex
	conns map[Lane]*quic.Conn
	// dialing holds, per lane, a channel that is non-nil while one
	// goroutine dials and binds that lane's connection; it is closed when
	// the attempt settles so the others wait for its result instead of
	// each dialing a connection of their own.
	dialing map[Lane]chan struct{}
	// The binding epoch each lane's connection was bound under. A
	// connection is bound to the session it presented, so one from an
	// earlier epoch cannot carry work allocated under the current one:
	// the frontend rejects a request whose retry key names another
	// session than the connection is bound to.
	connEpoch map[Lane]uint64
	// controls holds each lane's negotiation stream: it stays open for
	// the connection's life because a Close frame travels on it.
	controls map[Lane]*quic.Stream
	sem      chan struct{}
	// answers counts the requests that the frontend answered (see lost).
	answers atomic.Uint64
	// bound is what the last acknowledged Bind established.
	bound *binding
	// Reconnects performed (for tests).
	Reconnects int
	// Rollovers to a new session performed (for tests).
	Rollovers int
}

// New builds a client that dials `addr`.
func New(addr string, cfg Config) *Client {
	cfg = withDefaults(cfg)
	tlsConf := cfg.TLS.Clone()
	if len(tlsConf.NextProtos) == 0 {
		tlsConf.NextProtos = []string{ALPNNativeAPI}
	}
	c := &Client{
		cfg:       cfg,
		sem:       make(chan struct{}, cfg.Limits.MaxStreams),
		conns:     map[Lane]*quic.Conn{},
		connEpoch: map[Lane]uint64{},
		controls:  map[Lane]*quic.Stream{},
		dialing:   map[Lane]chan struct{}{},
	}
	c.dialFn = func(ctx context.Context) (*quic.Conn, error) {
		return quic.DialAddr(ctx, addr, tlsConf, &quic.Config{
			MaxIdleTimeout:  30 * time.Second,
			KeepAlivePeriod: 10 * time.Second,
		})
	}
	return c
}

// withDefaults fills the unset bounds.
func withDefaults(cfg Config) Config {
	if cfg.FrameTimeout == 0 {
		cfg.FrameTimeout = 10 * time.Second
	}
	if cfg.Limits.MaxStreams <= 0 {
		cfg.Limits.MaxStreams = 64
	}
	if cfg.Limits.MaxWait <= 0 {
		cfg.Limits.MaxWait = cfg.FrameTimeout
	}
	if cfg.BindingMargin == 0 {
		cfg.BindingMargin = 5 * time.Second
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return cfg
}

// newWithDialer is a test hook injecting a dialer (an in-process server).
func newWithDialer(cfg Config, dial func(ctx context.Context) (*quic.Conn, error)) *Client {
	cfg = withDefaults(cfg)
	return &Client{
		cfg:       cfg,
		dialFn:    dial,
		sem:       make(chan struct{}, cfg.Limits.MaxStreams),
		conns:     map[Lane]*quic.Conn{},
		connEpoch: map[Lane]uint64{},
		controls:  map[Lane]*quic.Stream{},
		dialing:   map[Lane]chan struct{}{},
	}
}

// connect returns the live unary-lane connection, dialing and binding
// (Hello) if needed. A binding presents the service token once.
func (c *Client) connect(ctx context.Context) (*quic.Conn, error) {
	return c.connectLane(ctx, LaneUnary)
}

// connectLane returns the live connection of `lane`, dialing and binding
// it if needed. Every lane binds the same session, so a binding that no
// longer admits work drops every lane first: the frontend refuses a
// rebind that names another session on a live connection, and a rolled
// over session needs fresh ones. Only one goroutine dials a lane at a
// time: the others wait for that attempt to settle and then re-check, so
// a burst of requests on a fresh or dropped client shares one connection
// per lane rather than opening one per request.
func (c *Client) connectLane(ctx context.Context, lane Lane) (*quic.Conn, error) {
	for {
		c.mu.Lock()
		stale := c.bound != nil && !c.bound.active(c.cfg.Clock(), c.cfg.BindingMargin) && len(c.conns) > 0
		c.mu.Unlock()
		if stale {
			c.dropAll()
		}
		// A rollover leaves lanes bound to the session before it. Handing one
		// back would put a retry key allocated under the new session on a
		// connection bound to the old one, which the frontend refuses - and
		// refuses again on every retry, because the same connection is
		// selected each time.
		c.dropSupersededLanes()
		c.mu.Lock()
		if conn := c.conns[lane]; conn != nil {
			c.mu.Unlock()
			return conn, nil
		}
		if wait := c.dialing[lane]; wait != nil {
			c.mu.Unlock()
			select {
			case <-wait:
				// The attempt settled: either it published a connection
				// or it failed and this goroutine takes its own turn.
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		c.dialing[lane] = done
		c.mu.Unlock()

		conn, control, err := c.dialAndBind(ctx, lane)
		c.mu.Lock()
		if err == nil {
			c.conns[lane], c.controls[lane] = conn, control
			if c.bound != nil {
				c.connEpoch[lane] = c.bound.epoch
			}
		}
		delete(c.dialing, lane)
		close(done)
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
		// Binding this lane may itself have rolled the session over, which
		// supersedes every other lane.
		c.dropSupersededLanes()
		c.mu.Lock()
		if existing := c.conns[lane]; existing != nil {
			c.mu.Unlock()
			return existing, nil
		}
		c.mu.Unlock()
		return conn, nil
	}
}

// dialAndBind dials one connection and binds it on `lane`, closing it on
// a failed bind so it never leaks. The negotiation stream comes back with
// the connection: it stays open for the connection's life.
func (c *Client) dialAndBind(ctx context.Context, lane Lane) (*quic.Conn, *quic.Stream, error) {
	conn, err := c.dialFn(ctx)
	if err != nil {
		return nil, nil, ErrNotConnected
	}
	control, err := c.bind(ctx, conn, lane)
	if err != nil {
		_ = conn.CloseWithError(2, "bind failed")
		return nil, nil, err
	}
	return conn, control, nil
}

// dropSupersededLanes closes the lanes bound under an earlier binding
// epoch than the current one, so the next use of each redials and binds
// the session in force.
func (c *Client) dropSupersededLanes() {
	c.mu.Lock()
	if c.bound == nil {
		c.mu.Unlock()
		return
	}
	current := c.bound.epoch
	var superseded []Lane
	for lane := range c.conns {
		if c.connEpoch[lane] != current {
			superseded = append(superseded, lane)
		}
	}
	c.mu.Unlock()
	for _, lane := range superseded {
		c.dropLane(lane, nil)
	}
}

// Session is the replicated session the frontend acknowledged at the
// last binding, when a token source is configured and a connection was
// bound.
func (c *Client) Session() ([16]byte, bool) {
	session, _, ok := c.Binding()
	return session, ok
}

// Binding is the session the frontend last acknowledged and the rollover
// epoch it belongs to. The epoch advances whenever a freshly exchanged
// credential established a new session, so a caller can tell whether the
// identity its outstanding work was allocated under is still current.
func (c *Client) Binding() ([16]byte, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bound == nil {
		return [16]byte{}, 0, false
	}
	return c.bound.session, c.bound.epoch, true
}

// BindingExpiry is when the acknowledged binding stops admitting work.
func (c *Client) BindingExpiry() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bound == nil {
		return time.Time{}, false
	}
	return c.bound.expiresAt, true
}

// Connect establishes and binds the connection now (the backend's Start
// does this so a refused binding fails startup rather than the first
// operation). It is idempotent on a live connection.
func (c *Client) Connect(ctx context.Context) error {
	_, err := c.connect(ctx)
	return err
}

// bind negotiates the connection: the Hello declaring `lane` travels on
// the control stream and the HelloAck is read back before anything else
// is sent, so a refused negotiation is never mistaken for a usable
// connection. The service token is then presented once in a Bind frame.
// The control stream is returned and stays open, because a Close frame
// travels on it.
func (c *Client) bind(ctx context.Context, conn *quic.Conn, lane Lane) (*quic.Stream, error) {
	var token string
	if c.cfg.Tokens != nil {
		t, err := c.cfg.Tokens.Token(ctx)
		if err != nil {
			return nil, err
		}
		token = t
	}
	hello, err := wire.Encode(wire.Hello{
		Role:         wire.RoleClient,
		ClusterID:    c.cfg.Cluster,
		DomainID:     c.cfg.Domain,
		Capabilities: []uint16{uint16(lane)},
	})
	if err != nil {
		return nil, err
	}
	helloCtx, cancel := context.WithTimeout(ctx, c.cfg.FrameTimeout)
	defer cancel()
	stream, err := conn.OpenStreamSync(helloCtx)
	if err != nil {
		return nil, ErrNotConnected
	}
	if err := writeFrameWithin(helloCtx, stream, hello); err != nil {
		return nil, ErrNotConnected
	}
	if err := readHelloAck(helloCtx, stream, lane); err != nil {
		return nil, err
	}
	if c.cfg.Tokens == nil {
		return stream, nil
	}
	if err := c.bindSession(ctx, conn, token); err != nil {
		return nil, err
	}
	return stream, nil
}

// readHelloAck reads the negotiation answer and requires the endpoint to
// have granted the lane the Hello declared. A Close frame carries the
// endpoint's rejection reason; anything else is a protocol violation.
func readHelloAck(ctx context.Context, stream *quic.Stream, lane Lane) error {
	answer, err := readOneFrame(ctx, stream)
	if err != nil {
		return ErrNegotiationRejected
	}
	msg, err := wire.Decode(answer)
	if err != nil {
		return ErrProtocol
	}
	switch m := msg.(type) {
	case wire.HelloAck:
		for _, capability := range m.Capabilities {
			if capability == uint16(lane) {
				return nil
			}
		}
		return ErrNegotiationRejected
	case wire.Close:
		return ErrNegotiationRejected
	default:
		return ErrProtocol
	}
}

// closeRejected is the close code a frontend refuses a binding with
// (spec/wire-v1.md: Rejected).
const closeRejected = 2

// reasonBindUnavailable is the close reason of a frontend that can't
// bind now, and that refuses no token by saying so (#320 follow-up).
const reasonBindUnavailable = "bind unavailable"

// bindSession presents the token on its own stream and requires a
// BindAck within the frame timeout; anything else the frontend answers
// (a Close, a reset) is a rejected binding and the connection is not
// used. Two exceptions keep the token: a frontend that says it can't bind
// now, and a wait that runs out before the frontend answers at all.
// ErrBindUnavailable says to bind again.
func (c *Client) bindSession(ctx context.Context, conn *quic.Conn, token string) error {
	frame, err := wire.EncodeBind(wire.Bind{Token: []byte(token)})
	if err != nil {
		return err
	}
	bindCtx, cancel := context.WithTimeout(ctx, c.cfg.FrameTimeout)
	defer cancel()
	stream, err := conn.OpenStreamSync(bindCtx)
	if err != nil {
		return ErrNotConnected
	}
	if err := writeFrameWithin(bindCtx, stream, frame); err != nil {
		return ErrBindRejected
	}
	_ = stream.Close()
	answer, err := readOneFrame(bindCtx, stream)
	if err != nil {
		if bindUnavailable(bindCtx, conn, err) {
			return ErrBindUnavailable
		}
		if bindCtx.Err() != nil {
			// The wait ran out here before the frontend said anything:
			// its own deadline starts after ours, so its answer (a
			// retryable close included) can still be on the way. Nothing
			// refused the token, so it is kept (#334 review).
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return ErrBindUnavailable
		}
		c.invalidateToken()
		return ErrBindRejected
	}
	if msg, err := wire.Decode(answer); err == nil {
		if closing, ok := msg.(wire.Close); ok && closing.Code == closeRejected &&
			string(closing.Reason) == reasonBindUnavailable {
			return ErrBindUnavailable
		}
	}
	ack, err := wire.DecodeBindAck(answer)
	if err != nil {
		c.invalidateToken()
		return ErrBindRejected
	}
	return c.adopt(ack, sha256.Sum256([]byte(token)))
}

// bindUnavailable says whether a bind read that failed with readErr was a
// frontend saying it can't bind now. The frontend ends the bind stream
// unanswered and then closes the connection with the reason, so the read
// can see either first: an ended stream waits, within ctx, for the close
// that explains it.
func bindUnavailable(ctx context.Context, conn *quic.Conn, readErr error) bool {
	said := func(err error) bool {
		var app *quic.ApplicationError
		return errors.As(err, &app) && app.Remote &&
			app.ErrorCode == closeRejected && app.ErrorMessage == reasonBindUnavailable
	}
	if said(readErr) {
		return true
	}
	select {
	case <-conn.Context().Done():
		return said(context.Cause(conn.Context()))
	case <-ctx.Done():
		return false
	}
}

// invalidateToken tells a caching token source that the credential it
// handed out was refused, so the next binding exchanges a fresh one.
func (c *Client) invalidateToken() {
	if source, ok := c.cfg.Tokens.(invalidator); ok {
		source.Invalidate()
	}
}

// adopt records what an acknowledgement established.
//
// A binding is not remembered forever: it carries the validity the
// frontend acknowledged, and a credential refresh legitimately produces
// a new session, because the STS admits a fresh assertion as a fresh
// admission. Refusing every later session would make ordinary credential
// rotation permanently unusable; adopting one silently would let the
// endpoint move this client's identity underneath it. So exactly one
// transition is a rollover: a credential this client has not presented
// before naming a session other than the current one. New work then
// continues under the new session while invocations already allocated
// keep the identity they were allocated under - their retry keys are
// what makes a retry the same invocation, and rewriting them would turn
// an unresolved write into a second write.
func (c *Client) adopt(ack wire.BindAck, credential [32]byte) error {
	expires := time.Unix(int64(ack.ExpiresAt), 0)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cfg.PinnedSession != nil && *c.cfg.PinnedSession != ack.Session {
		return ErrSessionConflict
	}
	switch {
	case c.bound == nil:
		c.bound = &binding{session: ack.Session, expiresAt: expires, credential: credential, epoch: 1}
	case c.bound.session == ack.Session:
		// A rebind of the same session refreshes its validity; the lanes
		// of one client bind one session.
		c.bound.credential = credential
		if expires.After(c.bound.expiresAt) {
			c.bound.expiresAt = expires
		}
	case c.bound.credential == credential:
		// One credential named two sessions: the endpoint is not
		// consistent about this client's identity. Fail closed.
		return ErrSessionConflict
	default:
		c.bound = &binding{session: ack.Session, expiresAt: expires, credential: credential, epoch: c.bound.epoch + 1}
		c.Rollovers++
	}
	return nil
}

// drop closes and forgets `failed` so the next call reconnects, but only
// while it is still the unary connection. A late failure from a
// connection that was already replaced must not close its healthy
// replacement; that stale connection was closed when it was dropped.
func (c *Client) drop(failed *quic.Conn) {
	if failed == nil {
		return
	}
	c.dropLane(LaneUnary, failed)
}

// silence is how long a connection may bring nothing at all, not even an
// acknowledgement of what was sent on it, before a request that gets no
// answer takes it to be dead.
const silence = time.Second

// attempt is a request on its way.
type attempt struct {
	ctx  context.Context
	conn *quic.Conn
	// began is when it asked for a stream, and answers the requests that
	// the frontend had answered by then.
	began   time.Time
	answers uint64
	// sent is when it got one, and packets what the connection had received
	// by then. Zero while it waits: nothing has been sent that the other
	// end would acknowledge, so silence says nothing.
	sent    time.Time
	packets uint64
}

// lost is called for a request that got no answer. All requests share the
// connection, so closing it costs every other one its answer, and it can't
// be bound again while the domain has no leader. A request whose time ran
// out, or whose caller gave up, says nothing about a connection that works.
// So then only the request ends, unless the connection brought nothing for
// a while: no packet, or no answer to any request in a whole frame timeout,
// as from a frontend that is cut off from its domain. In those cases, and
// after any other failure, the connection is dropped and the next call
// reconnects.
func (c *Client) lost(a attempt, err error) {
	// A stream's deadline can pass a moment before its context says so.
	gaveUp := a.ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded)
	silent := !a.sent.IsZero() && time.Since(a.sent) >= silence &&
		a.conn.ConnectionStats().PacketsReceived == a.packets
	unanswered := time.Since(a.began) >= c.cfg.FrameTimeout && c.answers.Load() == a.answers
	if gaveUp && a.conn.Context().Err() == nil && !silent && !unanswered {
		return
	}
	c.drop(a.conn)
}

// dropLane closes and forgets a lane's connection (only `conn` when
// given, so a newer connection is kept).
func (c *Client) dropLane(lane Lane, conn *quic.Conn) {
	c.mu.Lock()
	current := c.conns[lane]
	if current == nil || (conn != nil && current != conn) {
		c.mu.Unlock()
		return
	}
	control := c.controls[lane]
	delete(c.conns, lane)
	delete(c.connEpoch, lane)
	delete(c.controls, lane)
	c.Reconnects++
	c.mu.Unlock()
	if control != nil {
		_ = control.Close()
	}
	_ = current.CloseWithError(0, "drop")
}

// dropAll drops every lane, so each rebinds on its next use.
func (c *Client) dropAll() {
	c.mu.Lock()
	lanes := make([]Lane, 0, len(c.conns))
	for lane := range c.conns {
		lanes = append(lanes, lane)
	}
	c.mu.Unlock()
	for _, lane := range lanes {
		c.dropLane(lane, nil)
	}
}

// Close closes every lane and forgets the binding; a later Connect
// negotiates and binds afresh.
func (c *Client) Close() {
	c.mu.Lock()
	conns, controls := c.conns, c.controls
	c.conns, c.controls, c.bound = map[Lane]*quic.Conn{}, map[Lane]*quic.Stream{}, nil
	c.mu.Unlock()
	for _, control := range controls {
		_ = control.Close()
	}
	for _, conn := range conns {
		_ = conn.CloseWithError(0, "close")
	}
}

// Slot waits for one of the pool's places and returns what gives it back.
//
// The pool never holds more than MaxStreams requests in flight. A call
// that finds it full waits for a slot, for at most MaxWait (a frame
// timeout by default) and never past its context, and is then refused with ErrPoolExhausted,
// having sent nothing. Waiting is what an etcd client expects of its
// server: a Kubernetes API server starting up lists and watches every
// resource type at once, far past 64, and a refusal there fails those
// calls instead of queuing them behind the rest.
func (c *Client) Slot(ctx context.Context) (release func(), err error) {
	release = func() { <-c.sem }
	select {
	case c.sem <- struct{}{}:
		return release, nil
	default:
	}
	wait := time.NewTimer(c.cfg.Limits.MaxWait)
	defer wait.Stop()
	select {
	case c.sem <- struct{}{}:
		return release, nil
	case <-wait.C:
		return nil, ErrPoolExhausted
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Do is Send in a slot of its own.
func (c *Client) Do(ctx context.Context, frame []byte) (Outcome, error) {
	release, err := c.Slot(ctx)
	if err != nil {
		return Outcome{}, err
	}
	defer release()
	return c.Send(ctx, frame)
}

// Send sends an invocation's frame on a fresh stream and returns the
// outcome. The caller holds a Slot. A stream reset or a timeout is an
// explicit unknown outcome, never a silent success. If the connection is
// lost with it (see lost), the next call warm-reconnects with the same
// identity.
func (c *Client) Send(ctx context.Context, frame []byte) (Outcome, error) {
	conn, err := c.connect(ctx)
	if err != nil {
		return Outcome{}, err
	}
	request := attempt{conn: conn, began: time.Now(), answers: c.answers.Load()}
	streamCtx, cancel := context.WithTimeout(ctx, c.cfg.FrameTimeout)
	defer cancel()
	request.ctx = streamCtx
	stream, err := conn.OpenStreamSync(streamCtx)
	if err != nil {
		c.lost(request, err)
		return Outcome{Unknown: true}, nil
	}
	request.sent, request.packets = time.Now(), conn.ConnectionStats().PacketsReceived
	// A caller that gives up gives up its slot, and the frontend hears that
	// nobody waits for the answer.
	stop := context.AfterFunc(streamCtx, func() {
		stream.CancelRead(0)
		stream.CancelWrite(0)
	})
	defer stop()
	if err := writeFrameWithin(streamCtx, stream, frame); err != nil {
		c.lost(request, err)
		return Outcome{Unknown: true}, nil
	}
	_ = stream.Close()
	resp, err := readOneFrame(streamCtx, stream)
	if err != nil {
		// The request was sent but no response was established: a reset,
		// a timeout or a dropped connection is an explicit unknown
		// outcome, never a silent success.
		c.lost(request, err)
		return Outcome{Unknown: true}, nil
	}
	c.answers.Add(1)
	msg, err := wire.Decode(resp)
	if err != nil {
		return Outcome{}, ErrProtocol
	}
	response, ok := msg.(wire.Response)
	if !ok {
		return Outcome{}, ErrProtocol
	}
	if response.Tag == wire.OutcomePending {
		return Outcome{Unknown: true, Pending: true}, nil
	}
	if response.Tag == wire.OutcomeUnknown {
		return Outcome{Unknown: true}, nil
	}
	return Outcome{Response: &response}, nil
}
