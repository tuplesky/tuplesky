package backend_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tuplesky/tuplesky/adapters/kine/internal/fakedomain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// pastRecovery is how many sequences past its floor a client instance is
// refused for good: a window, and the most that one admission retires.
const pastRecovery = fakedomain.Window + 64

// together runs n calls, at most 32 at a time.
func together(n int, call func(i int)) { atOnce(n, 32, call) }

// atOnce runs n calls, at most `width` at a time.
func atOnce(n, width int, call func(i int)) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, width)
	for i := range n {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer wg.Done()
			call(i)
			<-slots
		}()
	}
	wg.Wait()
}

// byInstance counts the domain's log since the last reset by client
// instance: what it refused as outside the window, and what it executed.
func (b *bridge) byInstance() (refused, executed map[[16]byte]int) {
	refused, executed = map[[16]byte]int{}, map[[16]byte]int{}
	for _, l := range b.domain.Log() {
		if l.Op == "out-of-window" {
			refused[l.ClientInstance]++
		} else if l.Executed {
			executed[l.ClientInstance]++
		}
	}
	return refused, executed
}

var configured = [16]byte{4}

// Requests that the domain never executed, as in an outage, use up the
// client instance's window. Its next requests are refused, and would be for
// good: a refusal doesn't move the floor. Each operation still succeeds, and
// is executed once, and one new instance serves them all.
func TestTheBackendWritesAgainAfterAnOutageUsesUpItsWindow(t *testing.T) {
	br := startBridge(t, bridgeOptions{resolveAttempts: 1})
	br.domain.Lose.Store(true)
	together(pastRecovery+100, func(i int) {
		if _, err := br.backend.Create(ctxT(t), fmt.Sprintf("/registry/lost/%d", i), []byte("v"), 0); status.Code(err) != codes.Unavailable {
			t.Errorf("a create in the outage: %v", err)
		}
	})
	br.domain.Lose.Store(false)
	before := br.domain.Model().Revision()
	br.resetTrace()
	const n = 100
	together(n, func(i int) {
		if _, err := br.backend.Create(ctxT(t), fmt.Sprintf("/registry/after/%d", i), []byte("v"), 0); err != nil {
			t.Errorf("create %d: %v", i, err)
		}
	})
	if after := br.domain.Model().Revision(); after != before+n {
		t.Errorf("%d creates moved the revision from %d to %d", n, before, after)
	}
	refused, executed := br.byInstance()
	if len(refused) != 1 || refused[configured] == 0 {
		t.Errorf("refused by client instance: %v", refused)
	}
	if len(executed) != 1 || executed[configured] != 0 {
		t.Errorf("executed by client instance: %v", executed)
	}
}

// No outage is needed: one slow request holds the acknowledged prefix while
// the others go on. They go on under a new instance from the first refusal,
// and the slow one gets its answer under the identity it was sent with.
func TestTheBackendGoesOnWhileASlowRequestHoldsItsWindow(t *testing.T) {
	br := startBridge(t, bridgeOptions{frameTimeout: time.Minute})
	br.resetTrace()
	hold := make(chan struct{})
	br.domain.HoldOnce.Store(&hold)
	slow := make(chan error, 1)
	go func() {
		_, err := br.backend.Create(ctxT(t), "/registry/slow", []byte("v"), 0)
		slow <- err
	}()
	for br.domain.HoldOnce.Load() != nil {
		time.Sleep(time.Millisecond)
	}
	together(pastRecovery, func(int) {
		if _, _, err := br.backend.Get(ctxT(t), "/registry/other", 0, false); err != nil {
			t.Errorf("get: %v", err)
		}
	})
	refused, executed := br.byInstance()
	if len(refused) != 1 || refused[configured] == 0 {
		t.Errorf("refused by client instance: %v", refused)
	}
	// The window holds the slow request and these.
	if len(executed) != 2 || executed[configured] != fakedomain.Window-1 {
		t.Errorf("executed by client instance: %v", executed)
	}
	br.resetTrace()
	close(hold)
	if err := <-slow; err != nil {
		t.Fatalf("the slow create: %v", err)
	}
	if _, executed := br.byInstance(); len(executed) != 1 || executed[configured] != 1 {
		t.Errorf("the slow create, by client instance: %v", executed)
	}
}

// More calls at once than the window holds, all waiting behind the pool's
// few slots, use no sequences while they wait: none is refused, and the
// client keeps its instance.
func TestAQueueLongerThanTheWindowIsNotRefused(t *testing.T) {
	br := startBridge(t, bridgeOptions{frameTimeout: time.Minute})
	const n = 2 * fakedomain.Window
	atOnce(n, n, func(int) {
		if _, _, err := br.backend.Get(ctxT(t), "/registry/other", 0, false); err != nil {
			t.Errorf("get: %v", err)
		}
	})
	refused, executed := br.byInstance()
	if len(refused) != 0 || len(executed) != 1 || executed[configured] < n {
		t.Errorf("by client instance: refused %v, executed %v", refused, executed)
	}
}

// A call whose outcome is not known yet gives its slot back before it asks
// again. If it kept the slot, calls that hold all of them would each wait
// for one that none gives back.
func TestACallResolvesInASlotOfItsOwn(t *testing.T) {
	br := startBridge(t, bridgeOptions{maxStreams: 1, frameTimeout: 2 * time.Second})
	br.domain.PendingOnce.Store(true)
	if _, err := br.backend.Create(ctxT(t), "/registry/pending", []byte("v"), 0); err != nil {
		t.Fatalf("a create that is pending at first: %v", err)
	}
	if br.domain.PendingOnce.Load() {
		t.Fatal("no request was answered as pending")
	}
}
