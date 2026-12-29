package bench

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The same seed offers the same work. A comparison between two arms is
// a comparison between compositions only if the workload is the same
// one, so this is the property the whole measurement rests on.
func TestOneSeedOffersOneSequence(t *testing.T) {
	workload := Workload{
		Prefix: "/registry/bench/", Keyspace: 64, HotKeys: 4,
		ValueBytes: 8, ScanLimit: 16, Mix: ControlPlane,
	}
	draw := func() []Operation {
		rng := rand.New(rand.NewPCG(7, 11))
		out := make([]Operation, 0, 64)
		for i := 0; i < 64; i++ {
			out = append(out, workload.Next(rng))
		}
		return out
	}
	first, second := draw(), draw()
	for i := range first {
		if first[i].Kind != second[i].Kind || first[i].Key != second[i].Key {
			t.Fatalf("operation %d differs: %+v vs %+v", i, first[i], second[i])
		}
		if string(first[i].Value) != string(second[i].Value) {
			t.Fatalf("operation %d carries different bytes", i)
		}
	}
}

// Every kind the mix gives weight to is offered, and no kind it does
// not. A weight silently ignored would make a row report a workload
// nobody asked for.
func TestTheMixIsWhatIsOffered(t *testing.T) {
	workload := Workload{
		Prefix: "/registry/bench/", Keyspace: 8, HotKeys: 2,
		ValueBytes: 4, ScanLimit: 8,
		Mix: Mix{Put: 1, Get: 1, CompareAndSwap: 0, Scan: 0},
	}
	rng := rand.New(rand.NewPCG(1, 2))
	seen := map[Kind]int{}
	for i := 0; i < 400; i++ {
		seen[workload.Next(rng).Kind]++
	}
	if seen[KindCompareAndSwap] != 0 || seen[KindScan] != 0 {
		t.Fatalf("a zero weight was still offered: %v", seen)
	}
	if seen[KindPut] == 0 || seen[KindGet] == 0 {
		t.Fatalf("a weighted kind was never offered: %v", seen)
	}
}

func TestParseMixRefusesNonsense(t *testing.T) {
	for _, text := range []string{"", "put", "put=x", "sideways=1", "put=0"} {
		if _, err := ParseMix(text); err == nil {
			t.Fatalf("%q was accepted", text)
		}
	}
	mix, err := ParseMix("put=15,get=55,cas=25,scan=5")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if mix != (Mix{Put: 15, Get: 55, CompareAndSwap: 25, Scan: 5}) {
		t.Fatalf("parsed %+v", mix)
	}
}

// An empty distribution says so rather than reporting zeros. The whole
// report rests on a reader being able to tell "nothing happened" from
// "nobody measured".
func TestAnEmptyDistributionIsAbsentAndNotZero(t *testing.T) {
	var samples Samples
	empty := samples.Percentiles()
	if empty.Observed != nil || empty.Absent != NoSamples {
		t.Fatalf("an empty distribution reported %+v", empty)
	}
	for i := 1; i <= 100; i++ {
		samples.Add(time.Duration(i) * time.Millisecond)
	}
	full := samples.Percentiles()
	if full.Observed == nil {
		t.Fatal("a hundred samples reported nothing")
	}
	if full.Observed.Count != 100 {
		t.Fatalf("count %d", full.Observed.Count)
	}
	if *full.Observed.MinNs != uint64(time.Millisecond) {
		t.Fatalf("min %d", *full.Observed.MinNs)
	}
	if *full.Observed.MaxNs != uint64(100*time.Millisecond) {
		t.Fatalf("max %d", *full.Observed.MaxNs)
	}
	if *full.Observed.P50Ns < uint64(45*time.Millisecond) ||
		*full.Observed.P50Ns > uint64(55*time.Millisecond) {
		t.Fatalf("p50 %d", *full.Observed.P50Ns)
	}
}

// A run with no watcher reports that no event delay was measured; it
// does not report that events were instant.
func TestEventDelayWithoutAWatcherIsAbsent(t *testing.T) {
	events := observedEvents(nil, map[int64]time.Time{1: time.Now()})
	if events.Delivered.Observed != nil || events.Delivered.Absent != NotStated {
		t.Fatalf("reported %+v", events.Delivered)
	}
}

// A write whose event never arrived is counted as missed. A watcher
// that is behind is a finding, and a report that quietly dropped the
// sample would hide it.
func TestAWriteWithNoEventIsMissedAndNotDropped(t *testing.T) {
	now := time.Now()
	watcher := &backendWatcher{at: map[int64]time.Time{2: now.Add(5 * time.Millisecond)}}
	events := observedEvents(watcher, map[int64]time.Time{1: now, 2: now})
	if events.Missed != 1 {
		t.Fatalf("missed %d", events.Missed)
	}
	if events.Observed != 1 {
		t.Fatalf("observed %d", events.Observed)
	}
}

func TestPrefixEndIsTheExclusiveUpperBound(t *testing.T) {
	if got := prefixEnd("/registry/bench/"); got != "/registry/bench0" {
		t.Fatalf("prefixEnd = %q", got)
	}
	if got := prefixEnd("\xff\xff"); got != "" {
		t.Fatalf("an all-0xff prefix has no upper bound, got %q", got)
	}
}

// An error is either the one Unknown outcome or a bounded refusal, and
// the two are told apart before a report counts them. A loss or timeout
// experiment whose indeterminate operations were filed under refusals
// would report `unknown` as zero, which is the one number it exists to
// show.
func TestAnUnknownOutcomeIsNotARefusal(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"unknown after resolution",
			status.Error(codes.Unavailable, "outcome unknown after 3 resolutions; retry"),
			Unknown},
		{"unreachable", status.Error(codes.Unavailable, "not connected"),
			Refused("Unavailable")},
		{"deadline", context.DeadlineExceeded, Refused("deadline")},
		{"cancelled", context.Canceled, Refused("cancelled")},
		{"key exists", server.ErrKeyExists, Refused(status.Code(server.ErrKeyExists).String())},
		{"opaque", errors.New("something"), Refused(codes.Unknown.String())},
	}
	for _, c := range cases {
		if got := outcomeOf(c.err); got != c.want {
			t.Errorf("%s: outcomeOf = %q, want %q", c.name, got, c.want)
		}
	}
}

// scriptedBackend answers a create with whatever the test says and a
// read with a key that exists. Everything else is never called.
type scriptedBackend struct {
	server.Backend
	createErr error
	reads     int
}

func (b *scriptedBackend) Create(context.Context, string, []byte, int64) (int64, error) {
	return 0, b.createErr
}

func (b *scriptedBackend) Get(context.Context, string, int64, bool) (int64, *server.KeyValue, error) {
	b.reads++
	return 7, &server.KeyValue{Key: "k", ModRevision: 7}, nil
}

// Only the domain's own word that the key exists earns the recovery
// read. A create that timed out, lost its transport or was never
// established is reported as that, even though a read would find the
// key: the key being there says nothing about whether this write put it
// there, and an Established answer would hide the failure the run was
// meant to measure.
func TestOnlyAKeyThatExistsIsRecoveredByReading(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		want  string
		reads int
	}{
		{"key exists", server.ErrKeyExists, Established, 1},
		{"deadline", context.DeadlineExceeded, Refused("deadline"), 0},
		{"transport", status.Error(codes.Unavailable, "not connected"), Refused("Unavailable"), 0},
		{"unknown", status.Error(codes.Unavailable, "outcome unknown after 2 resolutions; retry"), Unknown, 0},
		{"denied", status.Error(codes.PermissionDenied, "not admitted"), Refused("PermissionDenied"), 0},
	}
	for _, c := range cases {
		b := &scriptedBackend{createErr: c.err}
		caller := &backendCaller{backend: b, seen: map[string]int64{}}
		answer := caller.Do(context.Background(), Operation{Kind: KindPut, Key: "k", Value: []byte("v")})
		if answer.Outcome != c.want {
			t.Errorf("%s: outcome %q, want %q", c.name, answer.Outcome, c.want)
		}
		if b.reads != c.reads {
			t.Errorf("%s: %d recovery reads, want %d", c.name, b.reads, c.reads)
		}
		if remembered := caller.revision("k") > 0; remembered != (c.want == Established) {
			t.Errorf("%s: revision remembered = %v", c.name, remembered)
		}
	}
}

// countingArm answers every operation at once and counts them.
type countingArm struct{ Arm }

func (countingArm) Name() string { return "counting" }
func (countingArm) Caller(int) (Caller, error) {
	return countingCaller{}, nil
}
func (countingArm) Stages(uint64) Stages { return Stages{} }

type countingCaller struct{}

func (countingCaller) Do(context.Context, Operation) Answer {
	time.Sleep(time.Millisecond)
	return Answer{Outcome: Established}
}
func (countingCaller) Close() {}

// A run asked for a time ends at that time, short of its operation cap,
// and one asked for a count alone offers exactly that count.
func TestAMeasuredTimeEndsTheRunBeforeItsCap(t *testing.T) {
	spec := Spec{
		Durability: "none", MeasuredOps: 1 << 30, WarmupOps: 4, Callers: 2,
		MeasuredFor: 100 * time.Millisecond, Deadline: time.Second,
		Workload: Workload{Prefix: "/", Keyspace: 4, HotKeys: 1, ValueBytes: 1, Mix: Mix{Put: 1}},
	}
	before := time.Now().UnixNano()
	report, window, err := Run(context.Background(), countingArm{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if wall := time.Duration(report.Achieved.WallNs); wall < 90*time.Millisecond || wall > 5*time.Second {
		t.Fatalf("the window was open %s", wall)
	}
	if report.Achieved.Completed == 0 || report.Achieved.Completed != report.Achieved.Offered {
		t.Fatalf("completed %d of %d offered", report.Achieved.Completed, report.Achieved.Offered)
	}
	if window.ClosedUnixNs-window.OpenedUnixNs != int64(report.Achieved.WallNs) ||
		window.OpenedUnixNs < before || window.ClosedUnixNs > time.Now().UnixNano() {
		t.Fatalf("the window is %+v of a run of %d ns", window, report.Achieved.WallNs)
	}
	if window.Service.Count != report.Achieved.Completed {
		t.Fatalf("%d service times for %d operations", window.Service.Count, report.Achieved.Completed)
	}
	spec.MeasuredFor, spec.MeasuredOps = 0, 20
	report, _, err = Run(context.Background(), countingArm{}, spec)
	if err != nil {
		t.Fatal(err)
	}
	if report.Achieved.Completed != 20 {
		t.Fatalf("a run of 20 operations completed %d", report.Achieved.Completed)
	}
}

// An open loop whose next arrival lies past the window neither waits for it
// nor ends early: the window is as long as it was asked to be.
func TestAnArrivalPastTheWindowIsNotWaitedFor(t *testing.T) {
	started := time.Now()
	report, _, err := Run(context.Background(), countingArm{}, Spec{
		Durability: "none", MeasuredOps: 2, Callers: 1, ArrivalNs: uint64(time.Minute),
		MeasuredFor: 100 * time.Millisecond, Deadline: time.Second,
		Workload: Workload{Prefix: "/", Keyspace: 4, HotKeys: 1, ValueBytes: 1, Mix: Mix{Put: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 30*time.Second {
		t.Fatalf("the run took %s", elapsed)
	}
	if wall := time.Duration(report.Achieved.WallNs); wall != 100*time.Millisecond || report.Achieved.Offered != 1 {
		t.Fatalf("offered %d over %s", report.Achieved.Offered, wall)
	}
}

// recordingKV keeps what the etcd arm asks for.
type recordingKV struct {
	clientv3.KV
	puts, gets int
	txn        *recordingTxn
}

func (k *recordingKV) Put(context.Context, string, string, ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	k.puts++
	return &clientv3.PutResponse{}, nil
}

func (k *recordingKV) Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	k.gets++
	return &clientv3.GetResponse{}, nil
}

func (k *recordingKV) Txn(context.Context) clientv3.Txn {
	k.txn = &recordingTxn{}
	return k.txn
}

type recordingTxn struct {
	compares    []clientv3.Cmp
	then, other []clientv3.Op
}

func (t *recordingTxn) If(cs ...clientv3.Cmp) clientv3.Txn   { t.compares = cs; return t }
func (t *recordingTxn) Then(ops ...clientv3.Op) clientv3.Txn { t.then = ops; return t }
func (t *recordingTxn) Else(ops ...clientv3.Op) clientv3.Txn { t.other = ops; return t }
func (t *recordingTxn) Commit() (*clientv3.TxnResponse, error) {
	return &clientv3.TxnResponse{}, nil
}

// The etcd arm sends the native client's shapes: an unconditional put,
// and a transaction that writes the key on both branches. A guarded put
// here would compare two different workloads.
func TestTheEtcdArmSendsTheNativeShapes(t *testing.T) {
	kv := &recordingKV{}
	caller := etcdCaller{kv: kv}
	for _, kind := range []Kind{KindPut, KindGet, KindCompareAndSwap} {
		answer := caller.Do(context.Background(), Operation{Kind: kind, Key: "k", Value: []byte("v")})
		if answer.Outcome != Established {
			t.Fatalf("%s: %q", kind, answer.Outcome)
		}
	}
	if kv.puts != 1 || kv.gets != 1 || kv.txn == nil {
		t.Fatalf("%d puts, %d gets, transaction %v", kv.puts, kv.gets, kv.txn)
	}
	if len(kv.txn.compares) != 1 || len(kv.txn.then) != 1 || len(kv.txn.other) != 1 {
		t.Fatalf("the transaction was %+v", kv.txn)
	}
	for _, branch := range []clientv3.Op{kv.txn.then[0], kv.txn.other[0]} {
		if !branch.IsPut() || string(branch.KeyBytes()) != "k" || string(branch.ValueBytes()) != "v" {
			t.Fatalf("a branch was %+v", branch)
		}
	}
}

// Callers reach every member in turn, as the native client's do.
func TestEtcdCallersAreSpreadOverTheMembers(t *testing.T) {
	arm := &EtcdArm{endpoints: []string{"a", "b", "c"}}
	seen := map[string]int{}
	for i := 0; i < 6; i++ {
		seen[arm.endpoint(i)]++
	}
	if len(seen) != 3 || seen["a"] != 2 || seen["b"] != 2 || seen["c"] != 2 {
		t.Fatalf("callers reached %v", seen)
	}
}
