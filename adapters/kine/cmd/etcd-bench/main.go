// etcd-bench offers `coord-wan-bench`'s work to a stock etcd cluster, so
// scripts/bench/lab.py can read TupleSky against etcd with TLS under one
// shape of load, without Jepsen's clients on either side.
//
//	etcd-bench -endpoints https://127.0.0.1:2379,... -ca ca.pem \
//	    -cert client.pem -key client-key.pem -callers 30 -measured-ops 40000
//
// The shapes are the Rust client's (crates/coord-wan-bench/src/workload.rs):
// the same keys, value sizes and weights, the same conditional transaction
// whose branches both write, and default (linearizable) reads. Every caller
// holds its own client, and so its own TLS connection, to one member; the
// callers are spread over the members as that client spreads its own over
// the frontends. The two draw their operations from different generators,
// so equal seeds give the same distribution and not the same sequence.
//
// The report is the part of `coord-wan-bench`'s that lab.py reads.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	objects = "/registry/bench/objects/"
	hot     = "/registry/bench/hot/"
)

// The kinds, under the names `coord-wan-bench` reports.
var kinds = []string{"put", "get", "contended-transaction", "transaction", "scan"}

type workload struct {
	weights         [5]uint32
	total           uint32
	keyspace        uint32
	hotKeys         uint32
	valueBytes      int
	transactionKeys int
	scanLimit       int64
}

func (w *workload) parseMix(text string) error {
	names := map[string]int{"put": 0, "get": 1, "contended": 2, "txn": 3, "scan": 4}
	for _, part := range strings.Split(text, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		at, known := names[name]
		weight, err := strconv.ParseUint(value, 10, 32)
		if !known || err != nil {
			return fmt.Errorf("`%s` is not a known name=weight", part)
		}
		w.weights[at] = uint32(weight)
		w.total += uint32(weight)
	}
	if w.total == 0 {
		return fmt.Errorf("a mix with no weight offers no work")
	}
	return nil
}

func (w *workload) pick(rng *rand.Rand) int {
	at := rng.Uint32N(w.total)
	for kind, weight := range w.weights {
		if at < weight {
			return kind
		}
		at -= weight
	}
	return 1
}

func (w *workload) key(rng *rand.Rand) string {
	return fmt.Sprintf("%s%08d", objects, rng.Uint32N(w.keyspace))
}

func (w *workload) value(rng *rand.Rand) string {
	out := make([]byte, w.valueBytes)
	for i := range out {
		out[i] = byte(rng.Uint32())
	}
	return string(out)
}

func (w *workload) do(ctx context.Context, cli *clientv3.Client, rng *rand.Rand, kind int) error {
	var err error
	switch kind {
	case 0:
		_, err = cli.Put(ctx, w.key(rng), w.value(rng))
	case 1:
		_, err = cli.Get(ctx, w.key(rng), clientv3.WithLimit(1))
	case 2:
		key := fmt.Sprintf("%s%04d", hot, rng.Uint32N(w.hotKeys))
		_, err = cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), ">", 0)).
			Then(clientv3.OpPut(key, w.value(rng))).
			Else(clientv3.OpPut(key, w.value(rng))).
			Commit()
	case 3:
		// etcd refuses two puts of one key in a transaction, so a
		// repeated draw is drawn again.
		seen := map[string]bool{}
		var puts []clientv3.Op
		for len(puts) < w.transactionKeys {
			key := w.key(rng)
			if seen[key] {
				continue
			}
			seen[key] = true
			puts = append(puts, clientv3.OpPut(key, w.value(rng)))
		}
		_, err = cli.Txn(ctx).Then(puts...).Commit()
	default:
		_, err = cli.Get(ctx, w.key(rng),
			clientv3.WithRange(clientv3.GetPrefixRangeEnd(objects)), clientv3.WithLimit(w.scanLimit))
	}
	return err
}

type percentiles struct {
	Count  int   `json:"count"`
	P50Ns  int64 `json:"p50_ns"`
	P99Ns  int64 `json:"p99_ns"`
	P999Ns int64 `json:"p999_ns"`
	MaxNs  int64 `json:"max_ns"`
}

func summarize(all []int64) percentiles {
	if len(all) == 0 {
		return percentiles{}
	}
	slices.Sort(all)
	at := func(q float64) int64 { return all[min(len(all)-1, int(q*float64(len(all))))] }
	return percentiles{len(all), at(0.50), at(0.99), at(0.999), all[len(all)-1]}
}

func run() error {
	endpoints := flag.String("endpoints", "", "comma-separated client URLs, one a member")
	ca := flag.String("ca", "", "the authority the members' certificates are verified against")
	cert := flag.String("cert", "", "client certificate")
	key := flag.String("key", "", "client key")
	seed := flag.Uint64("seed", 1, "workload seed")
	warmup := flag.Int64("warmup-ops", 600, "operations before measurement starts")
	measured := flag.Int64("measured-ops", 20000, "operations measured")
	callers := flag.Int("callers", 30, "concurrent callers, each with its own client")
	deadline := flag.Duration("deadline", 10*time.Second, "per-operation deadline")
	mix := flag.String("mix", "put=33,get=34,contended=33", "relative weights")
	keyspace := flag.Uint("keyspace", 1000, "distinct keys")
	hotKeys := flag.Uint("hot-keys", 3, "keys the conditional writes contend on")
	valueBytes := flag.Int("value-bytes", 32, "value size")
	transactionKeys := flag.Int("transaction-keys", 4, "keys a transaction writes")
	scanLimit := flag.Int64("scan-limit", 32, "rows a scan asks for")
	out := flag.String("out", "", "where to write the report")
	flag.Parse()

	w := workload{
		keyspace: uint32(*keyspace), hotKeys: uint32(*hotKeys), valueBytes: *valueBytes,
		transactionKeys: *transactionKeys, scanLimit: *scanLimit,
	}
	if err := w.parseMix(*mix); err != nil {
		return err
	}
	if uint(*transactionKeys) > *keyspace {
		return fmt.Errorf("a transaction of %d keys needs a keyspace of at least that", *transactionKeys)
	}
	pair, err := tls.LoadX509KeyPair(*cert, *key)
	if err != nil {
		return err
	}
	pem, err := os.ReadFile(*ca)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("%s holds no certificate", *ca)
	}
	members := strings.Split(*endpoints, ",")
	clients := make([]*clientv3.Client, *callers)
	for i := range clients {
		clients[i], err = clientv3.New(clientv3.Config{
			Endpoints:   []string{members[i%len(members)]},
			DialTimeout: 10 * time.Second,
			TLS:         &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: roots, MinVersion: tls.VersionTLS13},
			Logger:      zap.NewNop(),
		})
		if err != nil {
			return err
		}
		defer clients[i].Close()
	}

	// Each caller draws the next index and stops past the last, so the run
	// is a fixed number of operations and not a fixed time.
	var next, done, failed atomic.Int64
	total := *warmup + *measured
	samples := make([][5][]int64, *callers)
	reasons := map[string]int{}
	var mu sync.Mutex
	var start time.Time
	var started sync.Once
	var wg sync.WaitGroup
	for i, cli := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(*seed, uint64(i)))
			for {
				index := next.Add(1) - 1
				if index >= total {
					return
				}
				if index >= *warmup {
					started.Do(func() { mu.Lock(); start = time.Now(); mu.Unlock() })
				}
				kind := w.pick(rng)
				ctx, cancel := context.WithTimeout(context.Background(), *deadline)
				began := time.Now()
				err := w.do(ctx, cli, rng, kind)
				took := time.Since(began)
				cancel()
				if index < *warmup {
					continue
				}
				if err != nil {
					failed.Add(1)
					mu.Lock()
					reasons[err.Error()]++
					mu.Unlock()
					continue
				}
				done.Add(1)
				samples[i][kind] = append(samples[i][kind], took.Nanoseconds())
			}
		}()
	}
	wg.Wait()
	wall := time.Since(start)

	paths := map[string]any{}
	for kind, name := range kinds {
		var all []int64
		for i := range samples {
			all = append(all, samples[i][kind]...)
		}
		if len(all) > 0 {
			paths[name] = map[string]any{"samples": len(all), "service": summarize(all)}
		}
	}
	report, err := json.MarshalIndent(map[string]any{
		"achieved": map[string]any{
			"completed": done.Load(), "failed": failed.Load(), "wall_ns": wall.Nanoseconds(),
			"per_second": float64(done.Load()) / wall.Seconds(),
		},
		"paths":    paths,
		"refusals": reasons,
	}, "", "  ")
	if err != nil {
		return err
	}
	if *out == "" {
		fmt.Println(string(report))
		return nil
	}
	return os.WriteFile(*out, append(report, '\n'), 0o600)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "etcd-bench:", err)
		os.Exit(1)
	}
}
