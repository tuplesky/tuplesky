// Package backend implements Kine's `server.Backend` over the native API
// (task-46; design Sections 6.6, 19.5). Every backend method is exactly
// one logical native operation returning the revision and metadata Kine
// needs from one execution point: no remote pre-read, no follow-up
// CurrentRevision call, no SQL or TTL wrapper. A Kine `lease` is a TTL in
// seconds that becomes a hidden per-key binding created atomically with
// the write; the binding identity is derived from the stable invocation
// and never disclosed. Watch, Compact and WaitForSyncTo are task-47 and
// fail explicitly here.
package backend

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/tuplesky/tuplesky/adapters/kine/client"
	"github.com/tuplesky/tuplesky/adapters/kine/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Configuration and startup errors.
var (
	// ErrNoClient: no native client.
	ErrNoClient = errors.New("no native client")
	// ErrNoSession: the frontend acknowledged no session and none was
	// configured; the retry key cannot be formed.
	ErrNoSession = errors.New("no session bound")
	// ErrSessionMismatch: the acknowledged session is not the configured
	// one (fail closed: the domain binding would be wrong).
	ErrSessionMismatch = errors.New("bound session differs from the configured session")
	// ErrNotStarted: an operation before Start.
	ErrNotStarted = errors.New("backend not started")
	// ErrClosed: the backend was closed.
	ErrClosed = errors.New("backend closed")
)

// Event is one native invocation the backend performed (the trace of an
// operation: exactly one command per backend method).
type Event struct {
	// Op is the backend method ("Get", "Create", ...).
	Op string
	// Kind is the logical operation ("Range", "KineCreate", ...).
	Kind string
	// Sequence of the invocation.
	Sequence uint64
	// Resolves performed for an unknown outcome.
	Resolves int
	// Outcome names the result kind or the error class.
	Outcome string
	// CodecNs is the Go postcard encode of the request plus the decode
	// of the result. Measured only when an Observer is configured, so a
	// deployment that observes nothing pays nothing for it.
	CodecNs int64
	// NativeNs is frame out to answer in, resolutions included: the
	// transport and the consensus beneath it, with the Go work either
	// side of it excluded.
	NativeNs int64
	// PayloadBytes is the encoded request; ResultBytes the encoded
	// result. Zero when nothing was encoded or decoded.
	PayloadBytes int
	ResultBytes  int
}

// Config configures a Backend.
type Config struct {
	// Client is the bounded native client to the frontend.
	Client *client.Client
	// Cluster, Domain and Namespace bind this backend to exactly one
	// domain and one tenant namespace.
	Cluster   [16]byte
	Domain    [16]byte
	Namespace [16]byte
	// Session is the replicated session of the retry key. When the client
	// binds a token, the acknowledged session must equal it (nil adopts
	// the acknowledged one); without a token source it is required.
	Session *[16]byte
	// ClientInstance is this process's instance identity. The backend goes
	// on under a fresh random one if the domain refuses a request as
	// outside this one's window.
	ClientInstance [16]byte
	// DeadlineMs is the per-request deadline carried on the wire.
	DeadlineMs uint32
	// ResolveAttempts bounds identity resolution after an unknown outcome.
	ResolveAttempts int
	// AccountingPrefix is the keyspace DbSize accounts for (default "/").
	AccountingPrefix string
	// AccountingPageLimit is the page size of the accounting scan.
	AccountingPageLimit uint32
	// AccountingMaxPages bounds the scan; beyond it DbSize fails rather
	// than reporting a partial number.
	AccountingMaxPages int
	// StartWait bounds how long Start keeps binding again while the
	// frontend answers that it can't bind yet (default 60s).
	StartWait time.Duration
	// ListPageLimit is the most items one native read of a List asks for
	// (default and ceiling: the schema's page bound). A List wanting more
	// is read in pages of this size at one revision.
	ListPageLimit uint32
	// Observer receives one Event per native invocation.
	Observer func(Event)
	// SyncTimeout bounds WaitForSyncTo: a watch that has not processed
	// the awaited revision by then is terminated with a resumption error
	// rather than reported synced (default 30s).
	SyncTimeout time.Duration
	// WatchReconnectAttempts bounds consecutive failed reopen attempts of
	// a lost watch before it fails (default 5). A stream the peer accepts
	// but ends before it delivers a frame counts as a failed attempt; only
	// a stream that served a frame clears the count.
	WatchReconnectAttempts int
	// WatchReconnectBackoff is the base delay between reopen attempts.
	WatchReconnectBackoff time.Duration
	// WatchTeardownDelay pauses a terminated watch's teardown between the
	// cancellation request and closing its delivery channel. It is a
	// fault-injection hook for the cancellation barrier of WaitForSyncTo
	// and is zero in production.
	WatchTeardownDelay time.Duration
}

// Backend is the coord:// backend of one domain.
type Backend struct {
	cfg Config

	mu       sync.Mutex
	instance *client.Instance
	// epoch is the client binding epoch `instance` was built for. A later
	// epoch means the frontend acknowledged a new session, so new work is
	// allocated under a new instance.
	epoch uint64

	// root ends every watch and pending wait on Close.
	root   context.Context
	cancel context.CancelFunc

	wmu       sync.Mutex
	watches   map[uint64]*watchState
	nextWatch uint64
	// changed is replaced and closed whenever a watch frontier moves or a
	// watch ends, waking WaitForSyncTo.
	changed chan struct{}
}

// New validates the configuration.
func New(cfg Config) (*Backend, error) {
	if cfg.Client == nil {
		return nil, ErrNoClient
	}
	if cfg.DeadlineMs == 0 {
		cfg.DeadlineMs = 10_000
	}
	if cfg.ResolveAttempts <= 0 {
		cfg.ResolveAttempts = 3
	}
	if cfg.AccountingPrefix == "" {
		cfg.AccountingPrefix = "/"
	}
	if cfg.AccountingPageLimit == 0 {
		cfg.AccountingPageLimit = 256
	}
	if cfg.AccountingPageLimit > wire.MaxPageLimit {
		return nil, fmt.Errorf("accounting page limit above %d", wire.MaxPageLimit)
	}
	if cfg.AccountingMaxPages <= 0 {
		cfg.AccountingMaxPages = 64
	}
	if cfg.StartWait <= 0 {
		cfg.StartWait = 60 * time.Second
	}
	if cfg.ListPageLimit == 0 {
		cfg.ListPageLimit = wire.MaxPageLimit
	}
	if cfg.ListPageLimit > wire.MaxPageLimit {
		return nil, fmt.Errorf("list page limit above %d", wire.MaxPageLimit)
	}
	if cfg.SyncTimeout == 0 {
		cfg.SyncTimeout = 30 * time.Second
	}
	if cfg.WatchReconnectAttempts <= 0 {
		cfg.WatchReconnectAttempts = 5
	}
	if cfg.WatchReconnectBackoff == 0 {
		cfg.WatchReconnectBackoff = 200 * time.Millisecond
	}
	root, cancel := context.WithCancel(context.Background())
	return &Backend{cfg: cfg, root: root, cancel: cancel, watches: map[uint64]*watchState{}, changed: make(chan struct{})}, nil
}

// Close ends every watch, unblocks every pending synchronization wait
// and closes the native lanes. The edge calls it at shutdown.
func (b *Backend) Close() {
	b.cancel()
	b.wmu.Lock()
	b.wake()
	b.wmu.Unlock()
	b.cfg.Client.Close()
}

var _ server.Backend = (*Backend)(nil)

// Start connects and binds the frontend session, validates it against
// the configuration and creates the health key idempotently. A second
// Start keeps the instance (no new identity) and finds the key present.
//
// A frontend that can't bind yet says so, and says nothing about the
// credential: a voter answers that way until its barrier has been fresh
// once since it started (#320), which can be a moment after the domain
// itself is serving. Start binds again, backing off, and the whole loop
// -- every bind attempt and every wait -- runs under one deadline,
// StartWait, so no attempt outlives it. Every other refusal ends it at
// once; when the caller's own context ends, its error is the answer.
// The health write after the binding runs under the caller's context.
func (b *Backend) Start(ctx context.Context) error {
	bindCtx, cancel := context.WithTimeout(ctx, b.cfg.StartWait)
	defer cancel()
	backoff := 100 * time.Millisecond
	for {
		err := b.cfg.Client.Connect(bindCtx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return mapClientError(ctx.Err())
		}
		if bindCtx.Err() != nil {
			// StartWait ran out, during this attempt or before it: the
			// frontend has still not bound.
			return mapClientError(client.ErrBindUnavailable)
		}
		if !errors.Is(err, client.ErrBindUnavailable) {
			return mapClientError(err)
		}
		select {
		case <-time.After(backoff):
		case <-bindCtx.Done():
			if ctx.Err() != nil {
				return mapClientError(ctx.Err())
			}
			return mapClientError(err)
		}
		backoff = min(2*backoff, 2*time.Second)
	}
	b.mu.Lock()
	err := b.adoptBindingLocked()
	b.mu.Unlock()
	if err != nil {
		return err
	}
	// See kubernetes staging/src/k8s.io/apiserver/pkg/storage/storagebackend/factory/etcd3.go:
	// the API server's health check reads this key.
	_, err = b.Create(ctx, server.HealthKey, []byte(server.HealthVal), 0)
	if err != nil && !errors.Is(err, server.ErrKeyExists) {
		return err
	}
	return nil
}

// adoptBindingLocked makes the instance match the client's current
// binding. A new epoch means the frontend acknowledged a new session
// (an ordinary credential refresh does this), so later work is allocated
// under a fresh instance from sequence one. Invocations already
// allocated keep the instance they were allocated under: their retry
// keys and frames are already built, so an unresolved write is resolved
// as itself rather than re-sent as a different one.
func (b *Backend) adoptBindingLocked() error {
	session, epoch, bound := b.cfg.Client.Binding()
	switch {
	case bound && b.cfg.Session != nil && *b.cfg.Session != session:
		return ErrSessionMismatch
	case !bound && b.cfg.Session == nil:
		return ErrNoSession
	case !bound:
		session, epoch = *b.cfg.Session, 1
	}
	if b.instance != nil && b.epoch == epoch {
		return nil
	}
	b.instance = client.NewInstance(client.InstanceConfig{
		Cluster:  b.cfg.Cluster,
		Domain:   b.cfg.Domain,
		Session:  session,
		Instance: b.cfg.ClientInstance,
	})
	b.epoch = epoch
	return nil
}

// renewInstance replaces `spent`, whose request the domain refused as
// outside its window. The client's floor moves only when one of its
// requests is admitted, so a client that gets further past its window than
// one admission can retire is refused from then on, whatever it
// acknowledges. Abandoned requests take it there, such as an outage's, and
// so does one slow request that holds the acknowledged prefix. A new client
// instance has a floor of its own, from zero, in the same session.
//
// Requests already sent keep the identity they were sent under, as they do
// across a session rollover. Only the first of several refusals replaces
// the instance.
func (b *Backend) renewInstance(spent *client.Instance) error {
	var fresh [16]byte
	if _, err := rand.Read(fresh[:]); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.instance == spent {
		b.instance = spent.Renew(fresh)
	}
	return nil
}

func (b *Backend) instanceOrErr() (*client.Instance, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.instance == nil {
		return nil, ErrNotStarted
	}
	if err := b.adoptBindingLocked(); err != nil {
		return nil, err
	}
	return b.instance, nil
}

func kindName(op wire.LogicalOp) string {
	switch op.(type) {
	case wire.RangeOp:
		return "Range"
	case wire.KineCreateOp:
		return "KineCreate"
	case wire.KineUpdateOp:
		return "KineUpdate"
	case wire.KineDeleteOp:
		return "KineDelete"
	case wire.CompactOp:
		return "Compact"
	default:
		return "?"
	}
}

// invoke performs one operation as one native command. A command refused
// as outside its client's window changed nothing and never will, so the
// operation is issued once more, as a new command of a new client instance
// (see renewInstance).
func (b *Backend) invoke(ctx context.Context, op string, mk func(key wire.RetryKey) wire.LogicalOp) (wire.Result, error) {
	res, inst, err := b.command(ctx, op, mk)
	if err != nil || res.Kind != wire.OutcomeErrRejected || res.Reason != wire.RejectedRetryOutOfWindow {
		return res, err
	}
	if err := b.renewInstance(inst); err != nil {
		return wire.Result{}, status.Error(codes.Internal, err.Error())
	}
	res, _, err = b.command(ctx, op, mk)
	return res, err
}

// command performs exactly one native command: allocate a stable identity
// (the payload may depend on the retry key), send it, resolve an unknown
// outcome by identity a bounded number of times, and decode the result. It
// also returns the client instance that the command was allocated under.
func (b *Backend) command(ctx context.Context, op string, mk func(key wire.RetryKey) wire.LogicalOp) (wire.Result, *client.Instance, error) {
	// Before the wait for a slot, so that a frontend that can't be reached
	// is reported as that.
	if err := b.cfg.Client.Connect(ctx); err != nil {
		return wire.Result{}, nil, mapClientError(err)
	}
	// The sequence is allocated once there is a slot to send it in. A call
	// that queues for one, or gives up there, uses none, so a long queue
	// can't take this client past its window.
	release, err := b.cfg.Client.Slot(ctx)
	if err != nil {
		return wire.Result{}, nil, mapClientError(err)
	}
	release = sync.OnceFunc(release)
	defer release()
	// The identity an invocation is allocated under has to be the one the
	// connection is bound to, so the binding is made current before the
	// retry key is formed: connecting afterwards could roll the session
	// over underneath a key already built from the previous one.
	if err := b.cfg.Client.Connect(ctx); err != nil {
		return wire.Result{}, nil, mapClientError(err)
	}
	inst, err := b.instanceOrErr()
	if err != nil {
		return wire.Result{}, nil, status.Error(codes.Unavailable, err.Error())
	}
	var kind string
	var codec time.Duration
	var payloadBytes int
	observing := b.cfg.Observer != nil
	inv, err := inst.AllocateFor(b.cfg.DeadlineMs, func(key wire.RetryKey) ([]byte, [32]byte, error) {
		logical := wire.LogicalRequest{Namespace: b.cfg.Namespace, Op: mk(key)}
		kind = kindName(logical.Op)
		var at time.Time
		if observing {
			at = time.Now()
		}
		payload, err := logical.Encode()
		if observing {
			codec += time.Since(at)
		}
		if err != nil {
			return nil, [32]byte{}, err
		}
		payloadBytes = len(payload)
		return payload, client.CommandID(key, payload), nil
	})
	if err != nil {
		if errors.Is(err, wire.ErrInvalidLogical) {
			return wire.Result{}, nil, status.Error(codes.InvalidArgument, err.Error())
		}
		return wire.Result{}, nil, status.Error(codes.Internal, err.Error())
	}
	event := Event{Op: op, Kind: kind, Sequence: inv.Sequence, PayloadBytes: payloadBytes}
	res, err := b.exchange(ctx, release, inst, inv, &event)
	event.CodecNs += int64(codec)
	if err != nil {
		event.Outcome = "error: " + status.Code(err).String()
	}
	if b.cfg.Observer != nil {
		b.cfg.Observer(event)
	}
	return res, inst, err
}

// exchange sends the invocation and establishes its outcome under one
// identity: a transport loss or a Pending answer is followed by a
// resolution; a resolution the endpoint answers Unknown (it never saw the
// identity) re-sends the identical invocation, which an endpoint that did
// see it answers from its retained result. Attempts are bounded. The first
// is sent in the caller's slot, which release gives back; each other one
// waits for its own.
func (b *Backend) exchange(ctx context.Context, release func(), inst *client.Instance, inv client.Invocation, event *Event) (wire.Result, error) {
	// This invocation is finished with when the exchange returns, one
	// way or the other: an established outcome is its result, and an
	// outcome still unknown after the bounded resolutions is reported
	// to the caller as unknown and never asked about again under this
	// identity. Either way the backend is done with the sequence, so it
	// says so -- the domain retires invocation identities on the
	// client's word alone, and a client that kept quiet about the
	// sequences it had finished with would run its outstanding window
	// down to nothing and be refused for the life of its session.
	defer inst.Retire(inv.Sequence)
	resolveFrame, err := inst.ResolveFrame(inv)
	if err != nil {
		return wire.Result{}, status.Error(codes.Internal, err.Error())
	}
	observing := b.cfg.Observer != nil
	// One clock around the exchange, resolutions and their waits
	// included: what a caller waits for is the whole establishment of
	// the outcome, not the fastest attempt at it.
	var sent time.Time
	if observing {
		sent = time.Now()
	}
	out, err := b.cfg.Client.Send(ctx, inv.Frame)
	release()
	if err != nil {
		return wire.Result{}, mapClientError(err)
	}
	resolving := false
	for out.Unknown && event.Resolves < b.cfg.ResolveAttempts {
		if ctx.Err() != nil {
			return wire.Result{}, status.FromContextError(ctx.Err()).Err()
		}
		event.Resolves++
		frame := resolveFrame
		if resolving && !out.Pending {
			// The endpoint does not know the identity: re-send.
			frame = inv.Frame
			resolving = false
		} else {
			if out.Pending {
				select {
				case <-time.After(20 * time.Millisecond * time.Duration(event.Resolves)):
				case <-ctx.Done():
					return wire.Result{}, status.FromContextError(ctx.Err()).Err()
				}
			}
			resolving = true
		}
		out, err = b.cfg.Client.Do(ctx, frame)
		if err != nil {
			return wire.Result{}, mapClientError(err)
		}
	}
	if observing {
		event.NativeNs = int64(time.Since(sent))
	}
	if out.Unknown {
		// Never a silent success: the API server retries with a new
		// invocation, and conditional operations keep that safe.
		return wire.Result{}, status.Errorf(codes.Unavailable, "outcome unknown after %d resolutions; retry", event.Resolves)
	}
	resp := out.Response
	if resp.CommandID != inv.CommandID {
		return wire.Result{}, status.Error(codes.Internal, "response names another command identity")
	}
	if resp.Tag == wire.OutcomeErr {
		return wire.Result{}, mapWireError(resp.Code, resp.Detail)
	}
	var decodedAt time.Time
	if observing {
		decodedAt = time.Now()
	}
	res, err := wire.DecodeResult(resp.Result)
	if observing {
		event.CodecNs += int64(time.Since(decodedAt))
		event.ResultBytes = len(resp.Result)
	}
	if err != nil {
		return wire.Result{}, status.Error(codes.Internal, "undecodable result: "+err.Error())
	}
	if resp.HasRevision && resp.Revision != res.Revision {
		return wire.Result{}, status.Error(codes.Internal, "result and header revisions disagree")
	}
	event.Outcome = outcomeName(res.Kind)
	return res, nil
}

func outcomeName(kind wire.OutcomeKind) string {
	switch kind {
	case wire.OutcomeRange:
		return "Range"
	case wire.OutcomeKineCreated:
		return "KineCreated"
	case wire.OutcomeErrKeyExists:
		return "ErrKeyExists"
	case wire.OutcomeKineUpdated:
		return "KineUpdated"
	case wire.OutcomeKineDeleted:
		return "KineDeleted"
	case wire.OutcomeCompacted:
		return "Compacted"
	case wire.OutcomeErrCompacted:
		return "ErrCompacted"
	case wire.OutcomeErrFutureRevision:
		return "ErrFutureRevision"
	case wire.OutcomeErrLeaseExists:
		return "ErrLeaseExists"
	case wire.OutcomeErrSessionInvalid:
		return "ErrSessionInvalid"
	case wire.OutcomeErrPermissionDenied:
		return "ErrPermissionDenied"
	case wire.OutcomeErrRejected:
		return "ErrRejected"
	default:
		return fmt.Sprintf("outcome-%d", kind)
	}
}

func toInt64(v uint64) (int64, error) {
	if v > math.MaxInt64 {
		return 0, status.Error(codes.Internal, "revision above int64")
	}
	return int64(v), nil
}

// keyValue converts a Kine-facing entry; the lease is the TTL, never the
// hidden binding identity.
func keyValue(kv *wire.KineKv) *server.KeyValue {
	if kv == nil {
		return nil
	}
	return &server.KeyValue{
		Key:            string(kv.Key),
		Value:          kv.Value,
		Version:        int64(kv.Version),
		CreateRevision: int64(kv.CreateRevision),
		ModRevision:    int64(kv.ModRevision),
		Lease:          int64(kv.TTLSeconds),
	}
}

// rangeValue converts a read item. A read carries no Kine-facing TTL and
// the hidden binding identity is never disclosed, so Lease is 0.
func rangeValue(item wire.RangeItem) *server.KeyValue {
	return &server.KeyValue{
		Key:            string(item.Key),
		Value:          item.Entry.Value,
		Version:        int64(item.Entry.Version),
		CreateRevision: int64(item.Entry.CreateRevision),
		ModRevision:    int64(item.Entry.ModRevision),
	}
}

func revisionOption(revision int64) (*uint64, error) {
	if revision < 0 {
		return nil, status.Error(codes.InvalidArgument, "negative revision")
	}
	if revision == 0 {
		return nil, nil
	}
	r := uint64(revision)
	return &r, nil
}

func ttlSeconds(lease int64) (uint32, error) {
	if lease < 0 || lease > wire.MaxLeaseTTLSeconds {
		return 0, status.Errorf(codes.InvalidArgument, "lease (TTL seconds) out of range 0..=%d", wire.MaxLeaseTTLSeconds)
	}
	return uint32(lease), nil
}

// bindingFor derives the private binding of a write with a positive TTL.
func bindingFor(key wire.RetryKey, ttl uint32) *[16]byte {
	if ttl == 0 {
		return nil
	}
	b := client.KineBinding(key)
	return &b
}

// readErr maps a read outcome that is not a range to Kine's errors.
func readErr(res wire.Result) error {
	switch res.Kind {
	case wire.OutcomeRange:
		return nil
	case wire.OutcomeErrCompacted:
		return server.ErrCompacted
	case wire.OutcomeErrFutureRevision:
		return server.ErrFutureRev
	default:
		return mapOutcomeError(res)
	}
}

// Get is one revisioned exact-key read.
func (b *Backend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	at, err := revisionOption(revision)
	if err != nil {
		return 0, nil, err
	}
	res, err := b.invoke(ctx, "Get", func(wire.RetryKey) wire.LogicalOp {
		return wire.RangeOp{Range: wire.KeyRange{Key: []byte(key)}, Revision: at, Limit: 1, KeysOnly: keysOnly}
	})
	if err != nil {
		return 0, nil, err
	}
	rev, err := toInt64(res.Revision)
	if err != nil {
		return 0, nil, err
	}
	if err := readErr(res); err != nil {
		return rev, nil, err
	}
	if len(res.Items) == 0 {
		return rev, nil, nil
	}
	return rev, rangeValue(res.Items[0]), nil
}

// Create is one create-if-absent command with an atomic TTL binding.
func (b *Backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	ttl, err := ttlSeconds(lease)
	if err != nil {
		return 0, err
	}
	res, err := b.invoke(ctx, "Create", func(rk wire.RetryKey) wire.LogicalOp {
		return wire.KineCreateOp{Key: []byte(key), Value: value, TTLSeconds: ttl, Binding: bindingFor(rk, ttl)}
	})
	if err != nil {
		return 0, err
	}
	rev, err := toInt64(res.Revision)
	if err != nil {
		return 0, err
	}
	switch res.Kind {
	case wire.OutcomeKineCreated:
		return rev, nil
	case wire.OutcomeErrKeyExists:
		return rev, server.ErrKeyExists
	default:
		return rev, mapOutcomeError(res)
	}
}

// Update is one compare-mod-revision-and-update with TTL replacement;
// success and mismatch metadata come from the same execution point.
func (b *Backend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if revision <= 0 {
		return 0, nil, false, status.Error(codes.InvalidArgument, "update requires the expected modification revision")
	}
	ttl, err := ttlSeconds(lease)
	if err != nil {
		return 0, nil, false, err
	}
	res, err := b.invoke(ctx, "Update", func(rk wire.RetryKey) wire.LogicalOp {
		return wire.KineUpdateOp{Key: []byte(key), Value: value, ExpectedModRevision: uint64(revision), TTLSeconds: ttl, Binding: bindingFor(rk, ttl)}
	})
	if err != nil {
		return 0, nil, false, err
	}
	rev, err := toInt64(res.Revision)
	if err != nil {
		return 0, nil, false, err
	}
	if res.Kind != wire.OutcomeKineUpdated {
		return rev, nil, false, mapOutcomeError(res)
	}
	return rev, keyValue(res.Current), res.Updated, nil
}

// Delete is one conditional deletion keeping the zero-revision, absent
// and mismatch distinctions.
func (b *Backend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	expected, err := revisionOption(revision)
	if err != nil {
		return 0, nil, false, err
	}
	res, err := b.invoke(ctx, "Delete", func(wire.RetryKey) wire.LogicalOp {
		return wire.KineDeleteOp{Key: []byte(key), ExpectedModRevision: expected}
	})
	if err != nil {
		return 0, nil, false, err
	}
	rev, err := toInt64(res.Revision)
	if err != nil {
		return 0, nil, false, err
	}
	if res.Kind != wire.OutcomeKineDeleted {
		return rev, nil, false, mapOutcomeError(res)
	}
	return rev, keyValue(res.Prev), res.Deleted, nil
}

func interval(key, end string) (wire.KeyRange, error) {
	if end == "" {
		return wire.KeyRange{}, status.Error(codes.InvalidArgument, "list requires a range end")
	}
	if end == "\x00" {
		return wire.KeyRange{}, status.Error(codes.InvalidArgument, "from-key ranges are not in logical_v1")
	}
	return wire.KeyRange{Key: []byte(key), RangeEnd: []byte(end)}, nil
}

// List is one revisioned interval read with the bridge's limit, where 0
// is no limit, as in etcd. Kine asks for one item more than its caller's
// limit to learn whether more follow, so an API server's page of 10,000
// arrives here as 10,001: above the schema's page bound. A List that
// wants more than one native page is read in pages at the first page's
// revision (the requested one, or the one the first page was read at),
// so the items are one snapshot. The native page's own bound is never
// returned as the end of the list: a page that says more follow is
// followed.
func (b *Backend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	rng, err := interval(key, end)
	if err != nil {
		return 0, nil, err
	}
	if limit < 0 {
		return 0, nil, status.Error(codes.InvalidArgument, "negative limit")
	}
	at, err := revisionOption(revision)
	if err != nil {
		return 0, nil, err
	}
	var header int64
	var kvs []*server.KeyValue
	for {
		page := b.cfg.ListPageLimit
		if limit > 0 {
			if left := limit - int64(len(kvs)); left < int64(page) {
				page = uint32(left)
			}
		}
		snapshot := at
		pageRange := rng
		res, err := b.invoke(ctx, "List", func(wire.RetryKey) wire.LogicalOp {
			return wire.RangeOp{Range: pageRange, Revision: snapshot, Limit: page, KeysOnly: keysOnly}
		})
		if err != nil {
			return 0, nil, err
		}
		rev, err := toInt64(res.Revision)
		if err != nil {
			return 0, nil, err
		}
		if err := readErr(res); err != nil {
			return rev, nil, err
		}
		if at == nil {
			// Later pages hold this logical revision (Section 6.3).
			r := res.Revision
			at = &r
		}
		if kvs == nil {
			header = rev
			kvs = make([]*server.KeyValue, 0, len(res.Items))
		}
		for _, item := range res.Items {
			kvs = append(kvs, rangeValue(item))
		}
		if !res.More || len(res.Items) == 0 || (limit > 0 && int64(len(kvs)) >= limit) {
			return header, kvs, nil
		}
		next, ok := after(res.Items[len(res.Items)-1].Key)
		if !ok || string(next) >= end {
			return header, kvs, nil
		}
		rng.Key = next
	}
}

// Count is one revisioned count-only read.
func (b *Backend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	rng, err := interval(key, end)
	if err != nil {
		return 0, 0, err
	}
	at, err := revisionOption(revision)
	if err != nil {
		return 0, 0, err
	}
	res, err := b.invoke(ctx, "Count", func(wire.RetryKey) wire.LogicalOp {
		return wire.RangeOp{Range: rng, Revision: at, CountOnly: true}
	})
	if err != nil {
		return 0, 0, err
	}
	rev, err := toInt64(res.Revision)
	if err != nil {
		return 0, 0, err
	}
	if err := readErr(res); err != nil {
		return rev, 0, err
	}
	count, err := toInt64(res.Count)
	if err != nil {
		return 0, 0, err
	}
	return rev, count, nil
}

// CurrentRevision is the authoritative frontier: one ordered count-only
// read of the health key returns the domain revision in its header.
func (b *Backend) CurrentRevision(ctx context.Context) (int64, error) {
	res, err := b.invoke(ctx, "CurrentRevision", func(wire.RetryKey) wire.LogicalOp {
		return wire.RangeOp{Range: wire.KeyRange{Key: []byte(server.HealthKey)}, CountOnly: true}
	})
	if err != nil {
		return 0, err
	}
	if err := readErr(res); err != nil {
		return 0, err
	}
	return toInt64(res.Revision)
}

// after is the least key that sorts after `key`, for the next page of a
// scan to start at. A key shorter than the bound is followed by itself
// with a zero byte; a key at the bound has no longer successor, so its
// successor is the end of its own prefix -- no valid key sorts between.
// False when no key sorts after it.
func after(key []byte) ([]byte, bool) {
	if len(key) < wire.MaxKeyBytes {
		return append(append([]byte(nil), key...), 0), true
	}
	next, ok := prefixEnd(string(key))
	return []byte(next), ok
}

// prefixEnd is the exclusive end of a prefix interval (etcd convention).
func prefixEnd(prefix string) (string, bool) {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1]), true
		}
	}
	return "", false
}

// DbSize is a defined accounting of the bound domain: the key and value
// bytes of the current entries under the accounting prefix at one
// revision, read in bounded pages. Beyond the page bound it fails rather
// than report a partial or invented number.
func (b *Backend) DbSize(ctx context.Context) (int64, error) {
	end, ok := prefixEnd(b.cfg.AccountingPrefix)
	if !ok {
		return 0, status.Error(codes.InvalidArgument, "accounting prefix has no exclusive end")
	}
	var total int64
	var at *uint64
	start := b.cfg.AccountingPrefix
	for page := 0; page < b.cfg.AccountingMaxPages; page++ {
		rng := wire.KeyRange{Key: []byte(start), RangeEnd: []byte(end)}
		snapshot := at
		res, err := b.invoke(ctx, "DbSize", func(wire.RetryKey) wire.LogicalOp {
			return wire.RangeOp{Range: rng, Revision: snapshot, Limit: b.cfg.AccountingPageLimit}
		})
		if err != nil {
			return 0, err
		}
		if err := readErr(res); err != nil {
			return 0, err
		}
		if at == nil {
			// Later pages hold this logical revision (Section 6.3).
			r := res.Revision
			at = &r
		}
		for _, item := range res.Items {
			total += int64(len(item.Key) + len(item.Entry.Value))
		}
		if !res.More || len(res.Items) == 0 {
			return total, nil
		}
		next, ok := after(res.Items[len(res.Items)-1].Key)
		if !ok || string(next) >= end {
			return total, nil
		}
		start = string(next)
	}
	return 0, status.Errorf(codes.ResourceExhausted, "accounting scan exceeded %d pages", b.cfg.AccountingMaxPages)
}
