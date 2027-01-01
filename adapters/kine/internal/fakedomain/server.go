package fakedomain

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"time"

	quic "github.com/quic-go/quic-go"
	"github.com/tuplesky/tuplesky/adapters/kine/client"
	"github.com/tuplesky/tuplesky/adapters/kine/wire"
)

// Config configures the test domain.
type Config struct {
	// Token is the service token a Bind must present; empty requires no
	// binding.
	Token string
	// Session is the session acknowledged to a correct Bind.
	Session [16]byte
	// Admit, when set, decides what a Bind presenting `token` is
	// acknowledged with, so a test can drive real credential rotation:
	// a later credential may name a later session. It takes precedence
	// over Token and Session.
	Admit func(token string) (session [16]byte, expiresAt time.Time, ok bool)
	// Cert is the frontend's TLS identity.
	Cert tls.Certificate
}

// Logged is one frame the domain handled.
type Logged struct {
	// Kind: "bind", "request" or "resolve".
	Kind string
	// Op names the logical operation of a request.
	Op string
	// Session of the retry key (empty for a bind).
	Session [16]byte
	// Sequence of the retry key.
	Sequence uint64
	// CommandID the frame named (requests and resolutions).
	CommandID [32]byte
	// ClientInstance of the retry key (requests only).
	ClientInstance [16]byte
	// Executed says whether the model applied a command (a retained
	// result answers a retry without executing again).
	Executed bool
}

type retained struct {
	commandID [32]byte
	response  []byte
}

// Server is the in-process domain.
type Server struct {
	cfg    Config
	model  *Model
	udp    *net.UDPConn
	ln     *quic.Listener
	cancel context.CancelFunc

	mu       sync.Mutex
	retained map[wire.RetryKey]retained
	// floors is each client instance's retired floor, by its retry key with
	// the sequence left out.
	floors   map[wire.RetryKey]uint64
	log      []Logged
	conns    map[*quic.Conn]struct{}
	watchers map[*watcher]struct{}
	// HoldProgress suppresses progress frames (a source that never says
	// it processed a revision).
	HoldProgress atomic.Bool
	// ResetWatchOpens accepts every watch stream and resets it before a
	// frame is delivered (a peer that admits the open but never serves
	// it), so the client sees the stream lost at once.
	ResetWatchOpens atomic.Bool

	// PendingOnce answers the next Request with a Pending outcome (the
	// result is still retained for resolution).
	PendingOnce atomic.Bool
	// ForgetOnce answers the next ResolveRequest with Unknown.
	ForgetOnce atomic.Bool
	// ForgetAll answers every ResolveRequest with Unknown (the identity
	// is lost at the endpoint).
	ForgetAll atomic.Bool
	// PendingAlways answers every Request and ResolveRequest with Pending
	// after the first execution (an endpoint that never establishes).
	PendingAlways atomic.Bool
	// Lose answers every Request and ResolveRequest with Pending and
	// executes none, as a frontend does while the domain has no quorum.
	Lose atomic.Bool
	// HoldOnce holds the next Request until the channel is closed.
	HoldOnce atomic.Pointer[chan struct{}]
	// CrossSessionRefusals counts requests refused because their retry
	// key named a session other than the connection's binding.
	CrossSessionRefusals atomic.Uint64
	// Binds handled.
	Binds atomic.Int64
	// UnavailableBinds answers this many Binds as a frontend that can't
	// bind yet does (a voter whose barrier is not fresh since it
	// started): a Close saying "bind unavailable", before the token is
	// read.
	UnavailableBinds atomic.Int64
	// SilentBinds never answers this many Binds, after any unavailable
	// ones: the client's own wait has to end them.
	SilentBinds atomic.Int64
}

// SelfSigned makes a TLS 1.3 server identity for `name` and the pool that
// trusts it.
func SelfSigned(name string) (tls.Certificate, *x509.CertPool, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{name},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return cert, pool, nil
}

// Start listens on a loopback UDP port.
func Start(cfg Config) (*Server, error) {
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return nil, err
	}
	ln, err := quic.Listen(udp, &tls.Config{
		Certificates: []tls.Certificate{cfg.Cert},
		NextProtos:   []string{client.ALPNNativeAPI},
		MinVersion:   tls.VersionTLS13,
	}, &quic.Config{MaxIdleTimeout: 30 * time.Second})
	if err != nil {
		_ = udp.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{cfg: cfg, model: NewModel(), udp: udp, ln: ln, cancel: cancel, retained: map[wire.RetryKey]retained{}, floors: map[wire.RetryKey]uint64{}, conns: map[*quic.Conn]struct{}{}, watchers: map[*watcher]struct{}{}}
	s.model.published = s.publish
	s.model.compactWatches = s.compactWatches
	go func() {
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			go s.serve(ctx, conn)
		}
	}()
	return s, nil
}

// DropConnections closes every accepted connection (a frontend restart
// or network loss); the client must reconnect and resume.
func (s *Server) DropConnections() {
	s.mu.Lock()
	conns := s.conns
	s.conns = map[*quic.Conn]struct{}{}
	s.mu.Unlock()
	for conn := range conns {
		_ = conn.CloseWithError(4, "dropped")
	}
}

// Watchers is the number of open watches.
func (s *Server) Watchers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.watchers)
}

// Addr is the frontend address.
func (s *Server) Addr() string { return s.udp.LocalAddr().String() }

// Model is the domain state.
func (s *Server) Model() *Model { return s.model }

// Close stops the domain.
func (s *Server) Close() {
	s.cancel()
	_ = s.ln.Close()
	_ = s.udp.Close()
}

// Log returns the frames handled so far.
func (s *Server) Log() []Logged {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Logged(nil), s.log...)
}

// ResetLog clears the log.
func (s *Server) ResetLog() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = nil
}

func (s *Server) record(l Logged) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, l)
}

func (s *Server) serve(ctx context.Context, conn *quic.Conn) {
	// The session this connection is bound to. The real frontend binds a
	// session to the connection and authorizes work from that binding,
	// so a request whose retry key names another session is refused
	// there; modelling that is what makes a rolled-over client's stale
	// lane visible here instead of silently accepted.
	bound := &boundSession{}
	first := true
	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		if first {
			first = false
			go s.negotiate(stream)
			continue
		}
		go s.handle(stream, bound)
	}
}

// boundSession is one connection's binding.
type boundSession struct {
	mu      sync.Mutex
	session [16]byte
	bound   bool
}

func (b *boundSession) set(session [16]byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.session, b.bound = session, true
}

// admits reports whether work under `session` may travel on this
// connection. An unbound connection carries no session-scoped work.
func (b *boundSession) admits(session [16]byte) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.bound {
		return true
	}
	return b.session == session
}

// negotiate answers the Hello on the control stream and leaves it open,
// as the native endpoint does: a Close frame travels on it.
func (s *Server) negotiate(stream *quic.Stream) {
	frame, err := readFrame(stream)
	if err != nil {
		return
	}
	msg, err := wire.Decode(frame)
	if err != nil {
		return
	}
	hello, ok := msg.(wire.Hello)
	if !ok {
		out, _ := wire.Encode(wire.Close{Code: 1, Reason: []byte("first frame not hello")})
		_, _ = stream.Write(out)
		return
	}
	// Exactly one lane capability (the 0x0010..0x0013 block) declares the
	// connection's lane, as the native endpoint requires.
	granted := make([]uint16, 0, len(hello.Capabilities))
	for _, capability := range hello.Capabilities {
		if capability >= 0x0010 && capability <= 0x0013 {
			granted = append(granted, capability)
		}
	}
	if len(granted) != 1 {
		out, _ := wire.Encode(wire.Close{Code: 2, Reason: []byte("lane")})
		_, _ = stream.Write(out)
		return
	}
	out, _ := wire.Encode(wire.HelloAck{Capabilities: granted, MaxInflight: 64})
	_, _ = stream.Write(out)
}

func (s *Server) handle(stream *quic.Stream, bound *boundSession) {
	defer func() { _ = stream.Close() }()
	frame, err := readFrame(stream)
	if err != nil {
		return
	}
	var out []byte
	switch frame.Kind {
	case uint16(wire.KindBind):
		s.Binds.Add(1)
		s.record(Logged{Kind: "bind"})
		if s.UnavailableBinds.Add(-1) >= 0 {
			out, _ = wire.Encode(wire.Close{Code: 2, Reason: []byte("bind unavailable")})
			break
		}
		s.UnavailableBinds.Store(0)
		if s.SilentBinds.Add(-1) >= 0 {
			return
		}
		s.SilentBinds.Store(0)
		bind, err := wire.DecodeBind(frame)
		session, expires, ok := s.admit(err, bind)
		if ok {
			bound.set(session)
			out, _ = wire.EncodeBindAck(wire.BindAck{Session: session, ExpiresAt: uint64(expires.Unix()), Scope: 1, RuleGeneration: 1})
		} else {
			out, _ = wire.Encode(wire.Close{Code: 2, Reason: []byte("bind refused")})
		}
	default:
		msg, err := wire.Decode(frame)
		if err != nil {
			return
		}
		switch m := msg.(type) {
		case wire.Request:
			if !bound.admits(m.RetryKey.SessionID) {
				s.CrossSessionRefusals.Add(1)
				s.record(Logged{
					Kind:    "request",
					Op:      "wrong-session",
					Session: m.RetryKey.SessionID,
				})
				out = encodeResponse(wire.Response{
					Tag:    wire.OutcomeErr,
					Code:   0x0002,
					Detail: []byte("request session is not the connection's"),
				})
				break
			}
			out = s.request(m)
		case wire.ResolveRequest:
			out = s.resolve(m)
		case wire.WatchOpen:
			s.watch(stream, m)
			return
		case wire.WatchClose:
			// A cancel is its own request on its own stream, as it is
			// against the real frontend: the watch's own stream is the
			// one the domain is writing events on, and a caller does
			// not write onto it.
			s.cancelWatch(m.WatchID)
			out = closeFrame(m.WatchID, wire.WatchCancelled, nil)
		default:
			return
		}
	}
	_, _ = stream.Write(out)
}

// admit decides what a binding request establishes.
func (s *Server) admit(decodeErr error, bind wire.Bind) ([16]byte, time.Time, bool) {
	if decodeErr != nil {
		return [16]byte{}, time.Time{}, false
	}
	if s.cfg.Admit != nil {
		return s.cfg.Admit(string(bind.Token))
	}
	if s.cfg.Token != "" && string(bind.Token) == s.cfg.Token {
		return s.cfg.Session, time.Now().Add(time.Hour), true
	}
	return [16]byte{}, time.Time{}, false
}

func opName(op wire.LogicalOp) string {
	switch op.(type) {
	case wire.RangeOp:
		return "Range"
	case wire.KineCreateOp:
		return "KineCreate"
	case wire.KineUpdateOp:
		return "KineUpdate"
	case wire.KineDeleteOp:
		return "KineDelete"
	default:
		return "?"
	}
}

func encodeResponse(r wire.Response) []byte {
	out, _ := wire.Encode(r)
	return out
}

// The domain's window and the most sequences one command retires
// (`DEFAULT_WINDOW` and `MAX_RETIRE_PER_COMMAND` in coord-storage's retry.rs).
const (
	Window              = 1024
	maxRetirePerCommand = 64
)

// inWindow admits a new request of its client instance as coord-storage's
// `retire_and_admit` does: the window is measured from the floor that the
// request's own acknowledgement establishes, and a refusal moves nothing.
func (s *Server) inWindow(req wire.Request) bool {
	client, seq := req.RetryKey, req.RetryKey.RequestSequence
	client.RequestSequence = 0
	s.mu.Lock()
	defer s.mu.Unlock()
	floor := s.floors[client]
	floor = max(floor, min(req.AckThrough, seq-1, floor+maxRetirePerCommand))
	if seq > floor+Window {
		return false
	}
	s.floors[client] = floor
	return true
}

func (s *Server) request(req wire.Request) []byte {
	commandID := client.CommandID(req.RetryKey, req.Logical)
	if hold := s.HoldOnce.Swap(nil); hold != nil {
		<-*hold
	}
	if s.Lose.Load() {
		return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomePending})
	}
	s.mu.Lock()
	prior, seen := s.retained[req.RetryKey]
	s.mu.Unlock()
	if seen {
		if prior.commandID != commandID {
			s.record(Logged{Kind: "request", Op: "conflict", Session: req.RetryKey.SessionID, Sequence: req.RetryKey.RequestSequence, CommandID: commandID})
			return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomeErr, Code: 0x0001, Detail: []byte("identity conflict")})
		}
		s.record(Logged{Kind: "request", Op: "retained", Session: req.RetryKey.SessionID, Sequence: req.RetryKey.RequestSequence, CommandID: commandID})
		if s.PendingAlways.Load() {
			return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomePending})
		}
		return prior.response
	}
	logical, err := wire.DecodeLogical(req.Logical)
	if err != nil {
		s.record(Logged{Kind: "request", Op: "malformed", Session: req.RetryKey.SessionID, Sequence: req.RetryKey.RequestSequence, CommandID: commandID})
		return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomeErr, Code: 0x0003, Detail: []byte("malformed")})
	}
	if !s.inWindow(req) {
		s.record(Logged{Kind: "request", Op: "out-of-window", Session: req.RetryKey.SessionID, ClientInstance: req.RetryKey.ClientInstance, Sequence: req.RetryKey.RequestSequence, CommandID: commandID})
		refusal := wire.Result{Revision: s.model.Revision(), Kind: wire.OutcomeErrRejected, Reason: wire.RejectedRetryOutOfWindow}
		payload, _ := refusal.Encode()
		return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomeOk, Result: payload})
	}
	result, mutated := s.model.Apply(logical)
	s.record(Logged{Kind: "request", Op: opName(logical.Op), Session: req.RetryKey.SessionID, Sequence: req.RetryKey.RequestSequence, ClientInstance: req.RetryKey.ClientInstance, CommandID: commandID, Executed: true})
	payload, _ := result.Encode()
	resp := wire.Response{CommandID: commandID, Tag: wire.OutcomeOk, Result: payload}
	if mutated {
		resp.HasRevision, resp.Revision = true, result.Revision
	}
	encoded := encodeResponse(resp)
	s.mu.Lock()
	s.retained[req.RetryKey] = retained{commandID: commandID, response: encoded}
	s.mu.Unlock()
	if s.PendingAlways.Load() || s.PendingOnce.CompareAndSwap(true, false) {
		return encodeResponse(wire.Response{CommandID: commandID, Tag: wire.OutcomePending})
	}
	return encoded
}

func (s *Server) resolve(req wire.ResolveRequest) []byte {
	s.record(Logged{Kind: "resolve", Session: req.RetryKey.SessionID, Sequence: req.RetryKey.RequestSequence, CommandID: req.CommandID})
	if s.ForgetAll.Load() || s.ForgetOnce.CompareAndSwap(true, false) {
		return encodeResponse(wire.Response{CommandID: req.CommandID, Tag: wire.OutcomeUnknown})
	}
	if s.PendingAlways.Load() || s.Lose.Load() {
		return encodeResponse(wire.Response{CommandID: req.CommandID, Tag: wire.OutcomePending})
	}
	s.mu.Lock()
	prior, seen := s.retained[req.RetryKey]
	s.mu.Unlock()
	if !seen || prior.commandID != req.CommandID {
		return encodeResponse(wire.Response{CommandID: req.CommandID, Tag: wire.OutcomeUnknown})
	}
	return prior.response
}

func readFrame(stream *quic.Stream) (wire.Frame, error) {
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := stream.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			if frame, _, ferr := wire.NextFrame(buf); ferr == nil {
				return frame, nil
			}
		}
		if err != nil {
			frame, _, ferr := wire.NextFrame(buf)
			if ferr != nil {
				return wire.Frame{}, ferr
			}
			return frame, nil
		}
	}
}

// watcher is one open watch: its filter and an ordered outbound queue.
type watcher struct {
	open   wire.WatchOpen
	stream *quic.Stream
	queue  chan []byte
	done   chan struct{}
	once   sync.Once
	// final is the close frame the domain chose (nil: cancelled).
	final []byte
}

func (w *watcher) matches(key []byte) bool {
	if w.open.RangeEnd == nil {
		return string(key) == string(w.open.Key)
	}
	return string(key) >= string(w.open.Key) && string(key) < string(*w.open.RangeEnd)
}

func (w *watcher) enqueue(frame []byte) bool {
	select {
	case w.queue <- frame:
		return true
	default:
		return false
	}
}

func (w *watcher) close(final []byte) {
	w.once.Do(func() {
		w.final = final
		close(w.done)
	})
}

func closeFrame(id uint64, reason wire.WatchCloseReason, last *uint64) []byte {
	out, _ := wire.Encode(wire.WatchClose{WatchID: id, Reason: reason, LastCompleteRevision: last})
	return out
}

// watch registers the watch and replays under the model lock (an atomic
// replay/live boundary), then pumps the queue to the stream until the
// client cancels or the watch closes.
func (s *Server) watch(stream *quic.Stream, open wire.WatchOpen) {
	s.record(Logged{Kind: "watch-open", Sequence: open.WatchID})
	if s.ResetWatchOpens.Load() {
		stream.CancelWrite(0)
		return
	}
	w := &watcher{open: open, stream: stream, queue: make(chan []byte, 4096), done: make(chan struct{})}
	m := s.model
	m.mu.Lock()
	if open.StartRevision != nil && *open.StartRevision < m.compactFloor {
		m.mu.Unlock()
		_, _ = stream.Write(closeFrame(open.WatchID, wire.WatchCompacted, nil))
		_ = stream.Close()
		return
	}
	if open.StartRevision != nil {
		for _, r := range m.log {
			if r.Revision >= *open.StartRevision {
				s.deliver(w, r)
			}
		}
	}
	s.mu.Lock()
	s.watchers[w] = struct{}{}
	s.mu.Unlock()
	m.mu.Unlock()
	// Nothing is read from this stream. A caller ends the request half
	// of a stream it opens, so the open is the last thing that arrives
	// on it; what a watch needs after that -- a cancel -- is its own
	// request on its own stream.
	for {
		select {
		case frame := <-w.queue:
			if _, err := stream.Write(frame); err != nil {
				s.remove(w)
				return
			}
		case <-w.done:
			s.remove(w)
			final := w.final
			if final == nil {
				final = closeFrame(open.WatchID, wire.WatchCancelled, nil)
			}
			_, _ = stream.Write(final)
			_ = stream.Close()
			return
		}
	}
}

// cancelWatch ends every watch carrying `id`, as a client's cancel does.
func (s *Server) cancelWatch(id uint64) {
	s.mu.Lock()
	var cancelled []*watcher
	for w := range s.watchers {
		if w.open.WatchID == id {
			cancelled = append(cancelled, w)
		}
	}
	s.mu.Unlock()
	for _, w := range cancelled {
		s.record(Logged{Kind: "watch-cancel", Sequence: id})
		w.close(nil)
	}
}

func (s *Server) remove(w *watcher) {
	s.mu.Lock()
	delete(s.watchers, w)
	s.mu.Unlock()
}

// deliver queues one revision to a watch: its matching events as one
// complete batch, or a progress marker when the filter excluded it and
// progress was requested. Called under the model lock, so order equals
// revision order.
func (s *Server) deliver(w *watcher, r Revision) {
	var events []wire.Event
	for _, e := range r.Events {
		if w.matches(e.Key) {
			ev := e
			if !w.open.PrevKV {
				ev.PrevValue = nil
			}
			events = append(events, ev)
		}
	}
	var frame []byte
	switch {
	case len(events) > 0:
		frame, _ = wire.Encode(wire.WatchEvents{WatchID: w.open.WatchID, Revision: r.Revision, Events: events, Complete: true})
	case w.open.ProgressNotify && !s.HoldProgress.Load():
		frame, _ = wire.Encode(wire.WatchProgress{WatchID: w.open.WatchID, Revision: r.Revision})
	default:
		return
	}
	if !w.enqueue(frame) {
		last := r.Revision - 1
		w.close(closeFrame(w.open.WatchID, wire.WatchSlowConsumer, &last))
	}
}

// publish fans one new revision out to every open watch (under the model
// lock).
func (s *Server) publish(r Revision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for w := range s.watchers {
		s.deliver(w, r)
	}
}

// compactWatches closes the watches whose start revision fell below the
// new floor before they caught up: history they still need is gone.
func (s *Server) compactWatches(floor uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for w := range s.watchers {
		if w.open.StartRevision != nil && *w.open.StartRevision < floor && len(w.queue) > 0 {
			w.close(closeFrame(w.open.WatchID, wire.WatchCompacted, nil))
		}
	}
}
