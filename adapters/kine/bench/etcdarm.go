package bench

import (
	"context"
	"crypto/tls"
	"errors"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// EtcdArm drives etcd itself, with the operations `coord-wan-bench`
// offers a domain rather than the ones an API server does, so the two
// systems can be compared under one shape of load (task-d174).
//
// EdgeArm can't stand in for it: its writes are the guarded transactions
// the bridge accepts, which carry a revision this caller read. The native
// client's put is unconditional and its contended transaction compares
// against "written before", and both of those are what this arm sends.
type EtcdArm struct {
	endpoints []string
	tlsConf   *tls.Config

	mu      sync.Mutex
	clients []*clientv3.Client
}

// EtcdConfig is a client's side of an etcd cluster with mutual TLS.
type EtcdConfig struct {
	// Endpoints are every member's `https://host:port`. Callers are
	// spread over them round-robin, as `coord-wan-bench -frontends`
	// spreads its own over the voters.
	Endpoints []string
	// ServerName the members' certificate carries.
	ServerName string
	// ClientCertificate and ClientKey are the client's identity.
	ClientCertificate string
	ClientKey         string
	// ServerCA is the authority the members are verified against.
	ServerCA string
}

// NewEtcdArm prepares the arm.
func NewEtcdArm(cfg EtcdConfig) (*EtcdArm, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("the etcd arm needs at least one endpoint")
	}
	tlsConf, err := clientTLS(cfg.ClientCertificate, cfg.ClientKey, cfg.ServerCA, cfg.ServerName)
	if err != nil {
		return nil, err
	}
	return &EtcdArm{endpoints: cfg.Endpoints, tlsConf: tlsConf}, nil
}

// Name is the arm's name in a report.
func (a *EtcdArm) Name() string { return "etcd" }

// endpoint is the member the caller at `index` reaches.
func (a *EtcdArm) endpoint(index int) string {
	return a.endpoints[index%len(a.endpoints)]
}

// Caller opens one etcd client on its own connection to one member. It
// reads once before it is handed out, so the connection's handshake is
// not in the first operation's latency.
func (a *EtcdArm) Caller(index int) (Caller, error) {
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{a.endpoint(index)},
		TLS:         a.tlsConf,
		DialTimeout: 30 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.clients = append(a.clients, cli)
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cli.Get(ctx, "connected"); err != nil {
		return nil, err
	}
	return etcdCaller{kv: cli}, nil
}

// Watch observes nothing: event delay is measured through the edge.
func (a *EtcdArm) Watch(context.Context, string) (Watcher, error) {
	return nil, errors.New("the etcd arm observes no events; pass -observe-events=false")
}

// Stages states that etcd has none of the domain's stages.
func (a *EtcdArm) Stages(operations uint64) Stages {
	return Stages{
		Codec:       Missing(NotOnThisSide),
		Native:      Missing(NotOnThisSide),
		Credentials: Credentials{Operations: operations, Absent: NotOnThisSide},
		Commands:    Commands{Operations: operations, Absent: NotOnThisSide},
	}
}

// Close ends every client this arm opened.
func (a *EtcdArm) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, cli := range a.clients {
		_ = cli.Close()
	}
	a.clients = nil
}

type etcdCaller struct{ kv clientv3.KV }

func (c etcdCaller) Do(ctx context.Context, op Operation) Answer {
	var err error
	switch op.Kind {
	case KindGet:
		// Linearizable, etcd's default, as the domain's reads are.
		_, err = c.kv.Get(ctx, op.Key)
	case KindScan:
		_, err = c.kv.Get(ctx, op.From, clientv3.WithRange(op.To), clientv3.WithLimit(op.Limit))
	case KindPut:
		_, err = c.kv.Put(ctx, op.Key, string(op.Value))
	default:
		// `coord-wan-bench`'s contended transaction: the compare holds
		// for any key written before, and both branches write.
		write := clientv3.OpPut(op.Key, string(op.Value))
		_, err = c.kv.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(op.Key), ">", 0)).
			Then(write).Else(write).Commit()
	}
	if err != nil {
		return Answer{Outcome: outcomeOf(err)}
	}
	return Answer{Outcome: Established}
}

func (c etcdCaller) Close() {}
