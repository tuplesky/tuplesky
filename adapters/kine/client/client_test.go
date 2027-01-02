package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quic "github.com/quic-go/quic-go"
	"github.com/tuplesky/tuplesky/adapters/kine/wire"
)

// testCert makes a self-signed TLS 1.3 certificate for the server, and a
// RootCAs pool the client validates against (real trust/origin binding).
func testCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "frontend"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"frontend.local"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, _ := x509.MarshalPKCS8PrivateKey(key)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	parsed, _ := x509.ParseCertificate(der)
	pool.AddCert(parsed)
	return cert, pool
}

// serverBehavior decides how the server answers each request stream.
type serverBehavior struct {
	// reset: reset the response stream instead of answering.
	reset atomic.Bool
	// hang: never answer (client should time out).
	hang atomic.Bool
	// pending: answer with a Pending outcome (unknown).
	pending atomic.Bool
	// requests seen.
	requests atomic.Int64
	// expectToken: when non-empty, a Bind must present exactly this token
	// to be acknowledged with session; any other Bind is answered with a
	// Close.
	expectToken string
	session     [16]byte
	binds       atomic.Int64
	// refuseHello answers the negotiation with a Close instead of an ack.
	refuseHello atomic.Bool
	// unavailable answers a Bind as a frontend that can't bind now does:
	// the stream ends unanswered and the connection closes with code 2,
	// "bind unavailable".
	unavailable atomic.Bool
	// unavailableFrame answers a Bind with a Close frame saying the same.
	unavailableFrame atomic.Bool
	// bindSilent never answers a Bind: the client's wait runs out first.
	bindSilent atomic.Bool
}

// runServer starts an in-process quic-go frontend. It reads the control
// Hello, then answers each request stream per behavior.
func runServer(t *testing.T, cert tls.Certificate, b *serverBehavior) (string, func()) {
	t.Helper()
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := quic.Listen(udp, &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{ALPNNativeAPI},
		MinVersion:   tls.VersionTLS13,
	}, &quic.Config{MaxIdleTimeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			go serveConn(ctx, conn, b)
		}
	}()
	return udp.LocalAddr().String(), func() {
		cancel()
		_ = ln.Close()
		_ = udp.Close()
	}
}

func serveConn(ctx context.Context, conn *quic.Conn, b *serverBehavior) {
	first := true
	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		if first {
			first = false
			// Answer the Hello with the lane it declared, as the native
			// endpoint does, and leave the control stream open.
			go func(s *quic.Stream) {
				frame, err := readFramePayload(s)
				if err != nil {
					return
				}
				msg, err := wire.Decode(frame)
				if err != nil {
					return
				}
				hello, ok := msg.(wire.Hello)
				if !ok {
					return
				}
				if b.refuseHello.Load() {
					out, _ := wire.Encode(wire.Close{Code: 2, Reason: []byte("lane")})
					_, _ = s.Write(out)
					return
				}
				out, _ := wire.Encode(wire.HelloAck{Capabilities: hello.Capabilities, MaxInflight: 64})
				_, _ = s.Write(out)
			}(stream)
			continue
		}
		go func(s *quic.Stream) {
			frame, err := readFramePayload(s)
			if err != nil {
				return
			}
			if frame.Kind == uint16(wire.KindBind) {
				b.binds.Add(1)
				if b.bindSilent.Load() {
					<-conn.Context().Done()
					return
				}
				if b.unavailable.Load() {
					_ = s.Close()
					_ = conn.CloseWithError(2, "bind unavailable")
					return
				}
				bind, err := wire.DecodeBind(frame)
				var out []byte
				if b.unavailableFrame.Load() {
					out, _ = wire.Encode(wire.Close{Code: 2, Reason: []byte("bind unavailable")})
				} else if err == nil && b.expectToken != "" && string(bind.Token) == b.expectToken {
					out, _ = wire.EncodeBindAck(wire.BindAck{
						Session:        b.session,
						ExpiresAt:      uint64(time.Now().Add(time.Hour).Unix()),
						Scope:          1,
						RuleGeneration: 1,
					})
				} else {
					out, _ = wire.Encode(wire.Close{Code: 2, Reason: []byte("bind refused")})
				}
				_, _ = s.Write(out)
				_ = s.Close()
				return
			}
			b.requests.Add(1)
			msg, err := wire.Decode(frame)
			if err != nil {
				return
			}
			req, ok := msg.(wire.Request)
			if !ok {
				return
			}
			if b.hang.Load() {
				<-ctx.Done()
				return
			}
			if b.reset.Load() {
				s.CancelWrite(7)
				return
			}
			var resp wire.Response
			resp.CommandID = req.RetryKey.ClusterID16to32()
			if b.pending.Load() {
				resp.Tag = wire.OutcomePending
			} else {
				resp.Tag = wire.OutcomeOk
				resp.HasRevision = true
				resp.Revision = req.RetryKey.RequestSequence
				resp.Result = []byte("ok")
			}
			out, _ := wire.Encode(resp)
			_, _ = s.Write(out)
			_ = s.Close()
		}(stream)
	}
}

func readFramePayload(stream *quic.Stream) (wire.Frame, error) {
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

func clientTLS(pool *x509.CertPool) *tls.Config {
	return &tls.Config{
		RootCAs:    pool,
		ServerName: "frontend.local",
		NextProtos: []string{ALPNNativeAPI},
		MinVersion: tls.VersionTLS13,
	}
}

func instance() *Instance {
	return NewInstance(InstanceConfig{
		Cluster:  [16]byte{1},
		Domain:   [16]byte{2},
		Session:  [16]byte{3},
		Instance: [16]byte{4},
	})
}

func command(seq uint64) [32]byte {
	var c [32]byte
	c[0] = byte(seq)
	return c
}

func TestUnaryRequestOverRealTLS(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, FrameTimeout: 3 * time.Second})
	inst := instance()
	inv, err := inst.Allocate([]byte("put"), command(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.Do(context.Background(), inv.Frame)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if out.Unknown || out.Response == nil {
		t.Fatalf("expected established response, got %+v", out)
	}
	if out.Response.Revision != 1 || string(out.Response.Result) != "ok" {
		t.Fatalf("unexpected response %+v", out.Response)
	}
	if b.requests.Load() != 1 {
		t.Fatalf("server saw %d requests", b.requests.Load())
	}
}

func TestResetAndTimeoutAreUnknownThenWarmReconnect(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, FrameTimeout: 500 * time.Millisecond})
	inst := instance()

	// A stream reset is an explicit unknown outcome.
	b.reset.Store(true)
	inv, _ := inst.Allocate([]byte("a"), command(1), 0)
	out, err := c.Do(context.Background(), inv.Frame)
	if err != nil {
		t.Fatalf("reset Do: %v", err)
	}
	if !out.Unknown {
		t.Fatal("reset should be unknown")
	}
	// A timeout is an explicit unknown outcome.
	b.reset.Store(false)
	b.hang.Store(true)
	inv2, _ := inst.Allocate([]byte("b"), command(2), 0)
	out, err = c.Do(context.Background(), inv2.Frame)
	if err != nil {
		t.Fatalf("timeout Do: %v", err)
	}
	if !out.Unknown {
		t.Fatal("timeout should be unknown")
	}
	// Warm reconnect: the same invocation identity resolves after the
	// server recovers.
	b.hang.Store(false)
	reconnectsBefore := c.Reconnects
	retry, err := inst.Retry(inv2.Sequence, []byte("b"), command(2), 0)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if retry.Sequence != inv2.Sequence {
		t.Fatal("retry changed the sequence")
	}
	out, err = c.Do(context.Background(), retry.Frame)
	if err != nil {
		t.Fatalf("warm Do: %v", err)
	}
	if out.Unknown || out.Response == nil {
		t.Fatalf("warm reconnect should establish, got %+v", out)
	}
	if c.Reconnects <= reconnectsBefore-1 {
		t.Fatal("expected a reconnect after the drops")
	}
	// A pending answer is unknown, resolvable by identity.
	b.pending.Store(true)
	inv3, _ := inst.Allocate([]byte("c"), command(3), 0)
	out, _ = c.Do(context.Background(), inv3.Frame)
	if !out.Unknown {
		t.Fatal("pending should be unknown")
	}
	resolveFrame, err := inst.ResolveFrame(inv3)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := wire.NextFrame(resolveFrame); err != nil {
		t.Fatalf("resolve frame: %v", err)
	}
}

func TestPayloadConflictAndUnknownSequence(t *testing.T) {
	inst := instance()
	inv, err := inst.Allocate([]byte("x"), command(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	// The same payload rebuilds identically.
	again, err := inst.Retry(inv.Sequence, []byte("x"), command(1), 0)
	if err != nil || string(again.Frame) != string(inv.Frame) {
		t.Fatal("retry with the same payload must reproduce the frame")
	}
	// A different command id under the sequence is a conflict.
	if _, err := inst.Retry(inv.Sequence, []byte("y"), command(9), 0); err != ErrPayloadConflict {
		t.Fatalf("expected payload conflict, got %v", err)
	}
	// The bound command id with changed logical bytes or a changed
	// deadline is a conflict too: a retry never emits a different frame
	// under the same retry key.
	if _, err := inst.Retry(inv.Sequence, []byte("y"), command(1), 0); err != ErrPayloadConflict {
		t.Fatalf("expected payload conflict for changed logical bytes, got %v", err)
	}
	if _, err := inst.Retry(inv.Sequence, []byte("x"), command(1), 5); err != ErrPayloadConflict {
		t.Fatalf("expected payload conflict for changed deadline, got %v", err)
	}
	// An unallocated sequence.
	if _, err := inst.Retry(99, []byte("z"), command(9), 0); err != ErrUnknownSequence {
		t.Fatalf("expected unknown sequence, got %v", err)
	}
}

func TestStaleDropKeepsTheReplacementConnection(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, FrameTimeout: 3 * time.Second})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	old, err := c.dialFn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old.CloseWithError(0, "test") }()
	replacement, err := c.dialFn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = replacement.CloseWithError(0, "test") }()

	// A late failure from the old connection must not close the healthy
	// replacement that is now the shared connection.
	c.conns[LaneUnary] = replacement
	c.drop(old)
	if c.conns[LaneUnary] != replacement || c.Reconnects != 0 {
		t.Fatalf("stale drop touched the replacement: conn=%v reconnects=%d", c.conns[LaneUnary] == replacement, c.Reconnects)
	}
	if err := replacement.Context().Err(); err != nil {
		t.Fatalf("stale drop closed the replacement: %v", err)
	}
	// Dropping the connection that is actually current clears and closes
	// it, and a second drop of the same connection is a no-op.
	c.drop(replacement)
	if c.conns[LaneUnary] != nil || c.Reconnects != 1 {
		t.Fatalf("current drop: conn=%v reconnects=%d", c.conns[LaneUnary], c.Reconnects)
	}
	c.drop(replacement)
	if c.Reconnects != 1 {
		t.Fatalf("repeated drop counted again: %d", c.Reconnects)
	}
}

func TestConcurrentRequestsShareOneDial(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	addr, stop := runServer(t, cert, &b)
	defer stop()
	tlsConf := clientTLS(pool)
	var dials atomic.Int64
	c := newWithDialer(Config{Cluster: [16]byte{1}, Domain: [16]byte{2}, FrameTimeout: 3 * time.Second}, func(ctx context.Context) (*quic.Conn, error) {
		dials.Add(1)
		// A slow dial lets every caller observe the missing connection.
		time.Sleep(50 * time.Millisecond)
		return quic.DialAddr(ctx, addr, tlsConf, &quic.Config{MaxIdleTimeout: 30 * time.Second})
	})
	inst := instance()
	var wg sync.WaitGroup
	var failures atomic.Int64
	for i := 0; i < 8; i++ {
		inv, _ := inst.Allocate([]byte("p"), command(uint64(i+1)), 0)
		wg.Add(1)
		go func(f []byte) {
			defer wg.Done()
			out, err := c.Do(context.Background(), f)
			if err != nil || out.Unknown {
				failures.Add(1)
			}
		}(inv.Frame)
	}
	wg.Wait()
	if failures.Load() != 0 {
		t.Fatalf("%d requests failed", failures.Load())
	}
	if dials.Load() != 1 {
		t.Fatalf("expected one shared dial, got %d", dials.Load())
	}
}

func TestStreamPoolIsBounded(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	b.hang.Store(true)
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, Limits: PoolLimits{MaxStreams: 2, MaxWait: 500 * time.Millisecond}, FrameTimeout: 3 * time.Second})
	inst := instance()
	// Fill the two stream slots with hanging requests, then a third is
	// refused rather than opening more.
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		inv, _ := inst.Allocate([]byte("h"), command(uint64(i+1)), 0)
		wg.Add(1)
		go func(f []byte) {
			defer wg.Done()
			_, _ = c.Do(context.Background(), f)
		}(inv.Frame)
	}
	time.Sleep(300 * time.Millisecond)
	// A third waits for a slot, never opening a third stream, and is
	// refused once MaxWait passes with none free.
	inv, _ := inst.Allocate([]byte("h"), command(3), 0)
	began := time.Now()
	if _, err := c.Do(context.Background(), inv.Frame); err != ErrPoolExhausted {
		t.Fatalf("expected pool exhausted, got %v", err)
	}
	if waited := time.Since(began); waited < 400*time.Millisecond {
		t.Fatalf("refused after %v, without waiting for a slot", waited)
	}
	// It never waits past its own context.
	inv, _ = inst.Allocate([]byte("h"), command(4), 0)
	short, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Do(short, inv.Frame); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the caller's deadline, got %v", err)
	}
	if n := b.requests.Load(); n != 2 {
		t.Fatalf("the server saw %d requests with two slots held", n)
	}
	stop()
	wg.Wait()
}

// A call that finds the pool full is served once a slot frees, rather
// than refused: a burst past MaxStreams queues behind the calls in flight.
func TestAFullPoolQueuesTheNextCall(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	b.hang.Store(true)
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, Limits: PoolLimits{MaxStreams: 1}, FrameTimeout: 5 * time.Second})
	inst := instance()
	held, release := context.WithCancel(context.Background())
	done := make(chan struct{})
	inv, _ := inst.Allocate([]byte("h"), command(1), 0)
	go func() {
		defer close(done)
		_, _ = c.Do(held, inv.Frame)
	}()
	time.Sleep(300 * time.Millisecond)
	b.hang.Store(false)
	next, _ := inst.Allocate([]byte("n"), command(2), 0)
	result := make(chan error, 1)
	go func() {
		_, err := c.Do(context.Background(), next.Frame)
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("the second call returned %v while the only slot was held", err)
	case <-time.After(300 * time.Millisecond):
	}
	release()
	<-done
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("the queued call: %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("the queued call was not served once the slot freed")
	}
}

type staticTokens string

func (s staticTokens) Token(context.Context) (string, error) { return string(s), nil }

// A configured token source presents the token once per connection in a
// Bind frame and learns the acknowledged session; a refused binding
// never yields a usable connection.
func TestBindPresentsTokenOnceAndLearnsSession(t *testing.T) {
	cert, pool := testCert(t)
	b := &serverBehavior{expectToken: "svc-token", session: [16]byte{7, 7}}
	addr, stop := runServer(t, cert, b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Tokens: staticTokens("svc-token"), FrameTimeout: 2 * time.Second})
	if _, ok := c.Session(); ok {
		t.Fatal("session before binding")
	}
	inst := instance()
	for seq := uint64(1); seq <= 2; seq++ {
		inv, _ := inst.Allocate([]byte("op"), command(seq), 1000)
		out, err := c.Do(context.Background(), inv.Frame)
		if err != nil || out.Unknown {
			t.Fatalf("seq %d: %v %+v", seq, err, out)
		}
	}
	if got := b.binds.Load(); got != 1 {
		t.Fatalf("binds %d, want 1 per connection", got)
	}
	if s, ok := c.Session(); !ok || s != b.session {
		t.Fatalf("session %v %v", s, ok)
	}
	c.mu.Lock()
	current := c.conns[LaneUnary]
	c.mu.Unlock()
	c.drop(current)
	wrong := New(addr, Config{TLS: clientTLS(pool), Tokens: staticTokens("other"), FrameTimeout: 2 * time.Second})
	inv, _ := inst.Allocate([]byte("op"), command(3), 1000)
	if _, err := wrong.Do(context.Background(), inv.Frame); !errors.Is(err, ErrBindRejected) {
		t.Fatalf("refused binding: %v", err)
	}
	if _, ok := wrong.Session(); ok {
		t.Fatal("session after refusal")
	}
}

// countingTokens hands out one token and counts how often a binding told
// it to drop it.
type countingTokens struct {
	token       string
	invalidated atomic.Int64
}

func (s *countingTokens) Token(context.Context) (string, error) { return s.token, nil }
func (s *countingTokens) Invalidate()                           { s.invalidated.Add(1) }

// A frontend that can't bind now (its policy may be stale) says so before
// it reads the token, so the client keeps the token and binds again with
// it; a refused token is still dropped (#320 follow-up).
func TestBindUnavailableKeepsTheToken(t *testing.T) {
	cert, pool := testCert(t)
	for _, shape := range []string{"close after an empty stream", "close frame", "no answer within the wait"} {
		t.Run(shape, func(t *testing.T) {
			b := &serverBehavior{expectToken: "svc-token", session: [16]byte{7, 7}}
			timeout := 2 * time.Second
			switch shape {
			case "close frame":
				b.unavailableFrame.Store(true)
			case "no answer within the wait":
				// The frontend's own deadline starts after the client's,
				// so its retryable close can arrive after the client gave
				// up; the token is kept (#334 review).
				b.bindSilent.Store(true)
				timeout = 300 * time.Millisecond
			default:
				b.unavailable.Store(true)
			}
			addr, stop := runServer(t, cert, b)
			defer stop()
			tokens := &countingTokens{token: "svc-token"}
			c := New(addr, Config{TLS: clientTLS(pool), Tokens: tokens, FrameTimeout: timeout})
			inst := instance()
			inv, _ := inst.Allocate([]byte("op"), command(1), 1000)
			if _, err := c.Do(context.Background(), inv.Frame); !errors.Is(err, ErrBindUnavailable) {
				t.Fatalf("unavailable binding: %v", err)
			}
			if got := tokens.invalidated.Load(); got != 0 {
				t.Fatalf("token dropped %d times by a frontend that never read it", got)
			}
			if _, ok := c.Session(); ok {
				t.Fatal("session from an unavailable binding")
			}
			// The frontend can bind again: the kept token binds.
			b.unavailable.Store(false)
			b.unavailableFrame.Store(false)
			b.bindSilent.Store(false)
			inv, _ = inst.Allocate([]byte("op"), command(2), 1000)
			if out, err := c.Do(context.Background(), inv.Frame); err != nil || out.Unknown {
				t.Fatalf("bind again: %v %+v", err, out)
			}
			if s, ok := c.Session(); !ok || s != b.session {
				t.Fatalf("session %v %v", s, ok)
			}
			if got := tokens.invalidated.Load(); got != 0 {
				t.Fatalf("token dropped %d times", got)
			}
		})
	}
	// Control: a refused token is dropped.
	b := &serverBehavior{expectToken: "svc-token", session: [16]byte{7, 7}}
	addr, stop := runServer(t, cert, b)
	defer stop()
	tokens := &countingTokens{token: "other"}
	c := New(addr, Config{TLS: clientTLS(pool), Tokens: tokens, FrameTimeout: 2 * time.Second})
	inv, _ := instance().Allocate([]byte("op"), command(1), 1000)
	if _, err := c.Do(context.Background(), inv.Frame); !errors.Is(err, ErrBindRejected) {
		t.Fatalf("refused binding: %v", err)
	}
	if got := tokens.invalidated.Load(); got != 1 {
		t.Fatalf("refused token dropped %d times, want 1", got)
	}
}

// AllocateFor derives the payload from the allocated retry key and binds
// the resulting identity; a failing build consumes no sequence.
func TestAllocateForBindsDerivedIdentity(t *testing.T) {
	inst := instance()
	_, err := inst.AllocateFor(1, func(wire.RetryKey) ([]byte, [32]byte, error) {
		return nil, [32]byte{}, errors.New("no")
	})
	if err == nil {
		t.Fatal("build error swallowed")
	}
	var seen wire.RetryKey
	inv, err := inst.AllocateFor(1, func(key wire.RetryKey) ([]byte, [32]byte, error) {
		seen = key
		return []byte("p"), command(9), nil
	})
	if err != nil || inv.Sequence != 1 || seen.RequestSequence != 1 || seen.ClientInstance != [16]byte{4} {
		t.Fatalf("%v %+v %+v", err, inv, seen)
	}
	if _, err := inst.Retry(1, []byte("p"), command(8), 1); !errors.Is(err, ErrPayloadConflict) {
		t.Fatalf("conflict: %v", err)
	}
	if _, err := inst.Retry(1, []byte("p"), command(9), 1); err != nil {
		t.Fatal(err)
	}
}

// A released sequence no longer retains its binding, is not reused, and
// can no longer be retried: the instance holds one entry per request in
// flight, not one per request the process ever made.
func TestReleaseForgetsTheBindingWithoutReusingTheSequence(t *testing.T) {
	inst := instance()
	for seq := uint64(1); seq <= 3; seq++ {
		if _, err := inst.Allocate([]byte("op"), command(seq), 1); err != nil {
			t.Fatal(err)
		}
	}
	if len(inst.bound) != 3 {
		t.Fatalf("bindings retained before release: %d", len(inst.bound))
	}
	inst.Release(1)
	inst.Release(2)
	if len(inst.bound) != 1 {
		t.Fatalf("bindings retained after release: %d", len(inst.bound))
	}
	if _, err := inst.Retry(1, []byte("op"), command(1), 1); !errors.Is(err, ErrUnknownSequence) {
		t.Fatalf("retry of a released sequence: %v", err)
	}
	if _, err := inst.Retry(3, []byte("op"), command(3), 1); err != nil {
		t.Fatalf("retry of a retained sequence: %v", err)
	}
	inv, err := inst.Allocate([]byte("op"), command(4), 1)
	if err != nil || inv.Sequence != 4 {
		t.Fatalf("allocation after release reused a sequence: %v %+v", err, inv)
	}
	// Releasing an unknown or already released sequence is harmless.
	inst.Release(1)
	inst.Release(99)
	if len(inst.bound) != 2 {
		t.Fatalf("bindings retained: %d", len(inst.bound))
	}
}

// Waiting for a stream says nothing about the connection, however long and
// however quiet it is: the frontend may hold them all. A caller that gives
// up there leaves it to the others.
func TestGivingUpOnAStreamLeavesTheConnection(t *testing.T) {
	cert, pool := testCert(t)
	var b serverBehavior
	b.hang.Store(true)
	addr, stop := runServer(t, cert, &b)
	defer stop()
	c := New(addr, Config{TLS: clientTLS(pool), Cluster: [16]byte{1}, Domain: [16]byte{2}, Limits: PoolLimits{MaxStreams: 200}, FrameTimeout: time.Minute})
	inst := instance()
	// quic-go lets the client have 100 streams open, and one is the control
	// stream.
	const streams = 99
	held, release := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range streams {
		inv, _ := inst.Allocate([]byte("h"), command(uint64(i+1)), 0)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = c.Do(held, inv.Frame)
		}()
	}
	for until := time.Now().Add(10 * time.Second); b.requests.Load() < streams; time.Sleep(time.Millisecond) {
		if time.Now().After(until) {
			t.Fatalf("the server saw %d requests", b.requests.Load())
		}
	}
	inv, _ := inst.Allocate([]byte("n"), command(streams+1), 0)
	short, cancel := context.WithTimeout(context.Background(), silence+200*time.Millisecond)
	defer cancel()
	if out, err := c.Do(short, inv.Frame); err != nil || !out.Unknown {
		t.Errorf("the one without a stream: %+v, %v", out, err)
	}
	if n := b.requests.Load(); n != streams {
		t.Errorf("the server saw %d requests", n)
	}
	if c.Reconnects != 0 {
		t.Errorf("%d connections dropped", c.Reconnects)
	}
	release()
	wg.Wait()
	if c.Reconnects != 0 {
		t.Errorf("%d connections dropped once all gave up", c.Reconnects)
	}
}
