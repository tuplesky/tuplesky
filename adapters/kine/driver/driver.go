// Package driver registers the `coord://` scheme in Kine's driver
// registry (task-46; design Section 6.6). Importing it into a Kine build
// makes `drivers.New` construct the native backend for a coord:// DSN; a
// DSN alone cannot add the driver to an unmodified binary.
package driver

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/tuplesky/tuplesky/adapters/kine/backend"
	"github.com/tuplesky/tuplesky/adapters/kine/client"
)

// Scheme is the registered DSN scheme.
const Scheme = "coord"

// DSN errors.
var (
	// ErrInvalidDSN: the DSN is not `coord://frontend:port?...`.
	ErrInvalidDSN = errors.New("invalid coord DSN")
	// ErrInsecureOption: a DSN or TLS option that would weaken the edge.
	ErrInsecureOption = errors.New("insecure option is not permitted")
	// ErrNoTrustRoot: no CA to verify the frontend.
	ErrNoTrustRoot = errors.New("coord driver requires the frontend CA (--ca-file)")
)

func init() {
	drivers.Register(Scheme, New)
}

// DSN is the parsed data source: one frontend, one domain, one namespace
// and the workload credential inputs.
type DSN struct {
	// Frontend is host:port of the native frontend.
	Frontend string
	// ServerName is the TLS name expected of the frontend (default host).
	ServerName string
	// Cluster, Domain and Namespace bind the backend.
	Cluster   [16]byte
	Domain    [16]byte
	Namespace [16]byte
	// ClientInstance is the stable instance identity (random per process
	// unless given).
	ClientInstance [16]byte
	// Session pins the expected session (optional).
	Session *[16]byte
	// AssertionFile, STSURL and Audience feed the workload credential
	// provider.
	AssertionFile string
	STSURL        string
	Audience      string
	// STSCAFile is the CA that signs the STS endpoint's certificate. It
	// is required when the STS is served with a cluster CA the host trust
	// store does not carry; without it the host store is used. It never
	// disables verification.
	STSCAFile string
	// DeadlineMs is the per-request deadline.
	DeadlineMs uint32
	// MaxRequests is how many requests are in flight at a time (0: the
	// client's default, 64).
	MaxRequests int
}

// maxRequests is the most that max-requests may ask for: a client
// instance's window, past which the domain refuses a request.
const maxRequests = 1024

func parseID(q url.Values, name string, required bool) ([16]byte, bool, error) {
	var out [16]byte
	v := q.Get(name)
	if v == "" {
		if required {
			return out, false, fmt.Errorf("%w: %s is required", ErrInvalidDSN, name)
		}
		return out, false, nil
	}
	raw, err := hex.DecodeString(v)
	if err != nil || len(raw) != 16 {
		return out, false, fmt.Errorf("%w: %s must be 32 hex characters", ErrInvalidDSN, name)
	}
	copy(out[:], raw)
	return out, true, nil
}

var knownParams = map[string]bool{
	"cluster": true, "domain": true, "namespace": true, "client-instance": true,
	"session": true, "assertion": true, "sts": true, "audience": true,
	"sts-ca": true, "server-name": true, "deadline-ms": true, "max-requests": true,
}

// ParseDSN parses `coord://frontend:port?cluster=..&domain=..&namespace=..
// &assertion=/path&sts=https://...&audience=...` (the scheme prefix is
// optional, since Kine strips it). Unknown or insecure options are
// refused.
func ParseDSN(raw string) (DSN, error) {
	raw = strings.TrimPrefix(raw, Scheme+"://")
	u, err := url.Parse("coord://" + raw)
	if err != nil {
		return DSN{}, fmt.Errorf("%w: %v", ErrInvalidDSN, err)
	}
	if u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") {
		return DSN{}, fmt.Errorf("%w: expected frontend host:port with query options", ErrInvalidDSN)
	}
	if _, _, err := splitHostPort(u.Host); err != nil {
		return DSN{}, fmt.Errorf("%w: %v", ErrInvalidDSN, err)
	}
	q := u.Query()
	for name := range q {
		switch name {
		case "insecure", "skip-verify", "plaintext", "insecure-skip-verify":
			return DSN{}, fmt.Errorf("%w: %s", ErrInsecureOption, name)
		}
		if !knownParams[name] {
			return DSN{}, fmt.Errorf("%w: unknown option %s", ErrInvalidDSN, name)
		}
	}
	d := DSN{Frontend: u.Host, ServerName: u.Hostname(), DeadlineMs: 10_000}
	if d.Cluster, _, err = parseID(q, "cluster", true); err != nil {
		return DSN{}, err
	}
	if d.Domain, _, err = parseID(q, "domain", true); err != nil {
		return DSN{}, err
	}
	if d.Namespace, _, err = parseID(q, "namespace", true); err != nil {
		return DSN{}, err
	}
	instance, given, err := parseID(q, "client-instance", false)
	if err != nil {
		return DSN{}, err
	}
	if !given {
		if _, err := rand.Read(instance[:]); err != nil {
			return DSN{}, err
		}
	}
	d.ClientInstance = instance
	session, given, err := parseID(q, "session", false)
	if err != nil {
		return DSN{}, err
	}
	if given {
		d.Session = &session
	}
	d.AssertionFile, d.STSURL, d.Audience = q.Get("assertion"), q.Get("sts"), q.Get("audience")
	if d.AssertionFile == "" || d.STSURL == "" || d.Audience == "" {
		return DSN{}, fmt.Errorf("%w: assertion, sts and audience are required", ErrInvalidDSN)
	}
	if !strings.HasPrefix(d.STSURL, "https://") {
		return DSN{}, fmt.Errorf("%w: sts must be https", ErrInsecureOption)
	}
	d.STSCAFile = q.Get("sts-ca")
	if v := q.Get("server-name"); v != "" {
		d.ServerName = v
	}
	if v := q.Get("deadline-ms"); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n == 0 {
			return DSN{}, fmt.Errorf("%w: deadline-ms", ErrInvalidDSN)
		}
		d.DeadlineMs = uint32(n)
	}
	if v := q.Get("max-requests"); v != "" {
		n, err := strconv.ParseUint(v, 10, 32)
		if err != nil || n == 0 || n > maxRequests {
			return DSN{}, fmt.Errorf("%w: max-requests must be 1 to %d", ErrInvalidDSN, maxRequests)
		}
		d.MaxRequests = int(n)
	}
	return d, nil
}

func splitHostPort(hostport string) (string, string, error) {
	i := strings.LastIndex(hostport, ":")
	if i <= 0 || i == len(hostport)-1 {
		return "", "", errors.New("frontend must be host:port")
	}
	if _, err := strconv.ParseUint(hostport[i+1:], 10, 16); err != nil {
		return "", "", errors.New("frontend port is not a number")
	}
	return hostport[:i], hostport[i+1:], nil
}

// trustRoot loads the frontend CA; verification cannot be skipped.
func trustRoot(cfg *drivers.Config) (*x509.CertPool, error) {
	if cfg.BackendTLSConfig.SkipVerify {
		return nil, fmt.Errorf("%w: skip-verify", ErrInsecureOption)
	}
	if cfg.BackendTLSConfig.CAFile == "" {
		return nil, ErrNoTrustRoot
	}
	pem, err := os.ReadFile(cfg.BackendTLSConfig.CAFile)
	if err != nil {
		return nil, fmt.Errorf("frontend CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("frontend CA: no certificate found")
	}
	return pool, nil
}

// stsClient is the HTTP client the credential provider exchanges with:
// redirects and proxies are off, and the STS certificate is verified
// against the configured CA when one is given, the host store otherwise.
// Verification is never skipped.
func stsClient(caFile string) (*http.Client, error) {
	transport := &http.Transport{Proxy: nil}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("sts CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("sts CA: no certificate found")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects disabled")
		},
	}, nil
}

// New is the registered constructor: it never elects a leader (the
// domain's voters do), and returns the native backend.
// Opened is the constructed native path of one DSN: the backend Kine
// serves through, and the two pieces beneath it a measurement has to be
// able to ask questions of. Nothing here is a second composition -- it
// is the one [New] registers, handed back whole so that a benchmark
// measures the deployed path rather than a rebuilt likeness of it.
type Opened struct {
	// Backend is what Kine's bridge calls.
	Backend *backend.Backend
	// Client is the bounded native client beneath it.
	Client *client.Client
	// Credentials is the workload credential provider. Its exchange
	// count answers whether the path federates per operation.
	Credentials *client.Provider
	// DSN is what the endpoint parsed to.
	DSN DSN
}

// Open builds the native path of a coord:// DSN. [New] is this function
// with the pieces dropped; anything that needs them -- the overhead
// measurement of task-63 is the one caller -- takes this instead of
// assembling its own client, which would measure an assembly nothing
// deploys.
//
// `observer`, when it is not nil, receives one event per native
// invocation the backend performs. It is the trace that says how many
// commands one storage operation costs.
func Open(cfg *drivers.Config, observer func(backend.Event)) (*Opened, error) {
	dsn, err := ParseDSN(cfg.DataSourceName)
	if err != nil {
		return nil, err
	}
	pool, err := trustRoot(cfg)
	if err != nil {
		return nil, err
	}
	stsHTTP, err := stsClient(dsn.STSCAFile)
	if err != nil {
		return nil, err
	}
	provider := client.NewProvider(client.ProviderConfig{
		TokenFile: dsn.AssertionFile,
		STSURL:    dsn.STSURL,
		Audience:  dsn.Audience,
		HTTP:      stsHTTP,
	})
	native := client.New(dsn.Frontend, client.Config{
		TLS: &tls.Config{
			RootCAs:    pool,
			ServerName: dsn.ServerName,
			MinVersion: tls.VersionTLS13,
		},
		Tokens:        provider,
		Cluster:       dsn.Cluster,
		Domain:        dsn.Domain,
		PinnedSession: dsn.Session,
		FrameTimeout:  time.Duration(dsn.DeadlineMs) * time.Millisecond,
		Limits:        client.PoolLimits{MaxStreams: dsn.MaxRequests},
	})
	b, err := backend.New(backend.Config{
		Client:         native,
		Cluster:        dsn.Cluster,
		Domain:         dsn.Domain,
		Namespace:      dsn.Namespace,
		Session:        dsn.Session,
		ClientInstance: dsn.ClientInstance,
		DeadlineMs:     dsn.DeadlineMs,
		Observer:       observer,
	})
	if err != nil {
		return nil, err
	}
	return &Opened{Backend: b, Client: native, Credentials: provider, DSN: dsn}, nil
}

// New is the registry entry point: Kine asks for a backend and gets one.
func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	opened, err := Open(cfg, nil)
	if err != nil {
		return false, nil, err
	}
	return false, opened.Backend, nil
}
