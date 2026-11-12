package session

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
)

var testSpec = cluster.Spec{Brokers: 1, Major: 3, Minor: 7, Topics: []cluster.Topic{{Name: "t", Partitions: 1}}}

// tracker records every session a test provisions, so it can check that none outlives its close.
type tracker struct {
	mu       sync.Mutex
	sessions []*Session
	count    atomic.Int32
}

func (tr *tracker) provision(id string) func() (*Session, error) {
	return func() (*Session, error) {
		tr.count.Add(1)
		s, err := New(context.Background(), id, testSpec, 0)
		if err == nil {
			tr.mu.Lock()
			tr.sessions = append(tr.sessions, s)
			tr.mu.Unlock()
		}
		return s, err
	}
}

func (tr *tracker) allClosed(t *testing.T) {
	t.Helper()
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, s := range tr.sessions {
		if !s.Closed() {
			t.Errorf("session %s outlived its close: a cluster is still running", s.ID())
		}
	}
}

func TestStartIsIdempotentPerIdAndAConcurrentStartWaitsForTheOneInProgress(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	gate := make(chan struct{})
	slow := func() (*Session, error) { <-gate; return tr.provision("a")() }

	var wg sync.WaitGroup
	results := make([]*Session, 8)
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := r.Start(context.Background(), "a", "spec", "conn", slow)
			if err != nil {
				t.Error(err)
			}
			results[i] = s
		}()
	}
	time.Sleep(50 * time.Millisecond) // let every start reach the registry while the first is provisioning
	close(gate)
	wg.Wait()

	if tr.count.Load() != 1 {
		t.Fatalf("the cluster must be provisioned once, was %d times", tr.count.Load())
	}
	for _, s := range results {
		if s != results[0] || s == nil {
			t.Fatal("every start of the same id must get the same session")
		}
	}
	r.CloseAll()
	tr.allClosed(t)
}

func TestTheSameIdWithAnotherSpecificationIsRefused(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	if _, err := r.Start(context.Background(), "a", "one", nil, tr.provision("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Start(context.Background(), "a", "two", nil, tr.provision("a")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists, got %v", err)
	}
	r.CloseAll()
}

func TestAStartAfterItsCloseProvisionsNothing(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	r.Close("a") // an id the registry has never seen: remembered as abandoned

	_, err := r.Start(context.Background(), "a", "spec", nil, tr.provision("a"))

	if !errors.Is(err, ErrAborted) || tr.count.Load() != 0 {
		t.Fatalf("a late start must be aborted and provision nothing: %v (provisioned %d)", err, tr.count.Load())
	}
}

func TestACloseThatOvertakesItsStartInProgressReleasesWhatTheStartProvisioned(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	gate := make(chan struct{})
	slow := func() (*Session, error) { <-gate; return tr.provision("a")() }
	startResult := make(chan error, 1)
	go func() {
		_, err := r.Start(context.Background(), "a", "spec", nil, slow)
		startResult <- err
	}()
	time.Sleep(50 * time.Millisecond)

	closed := make(chan struct{})
	go func() { r.Close("a"); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close must not return while the start is still provisioning: it has nothing to release yet")
	case <-time.After(50 * time.Millisecond):
	}
	close(gate)
	<-closed

	if err := <-startResult; !errors.Is(err, ErrAborted) {
		t.Fatalf("the start must be told it was abandoned, got %v", err)
	}
	tr.allClosed(t)
	if r.Open() != 0 {
		t.Fatalf("nothing may remain, %d sessions are open", r.Open())
	}
}

func TestAStartThatFailedLeavesNothingAndTheIdMayStartAgain(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	boom := errors.New("boom")
	if _, err := r.Start(context.Background(), "a", "spec", nil, func() (*Session, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if r.Open() != 0 {
		t.Fatal("a failed start leaves no entry")
	}
	if _, err := r.Start(context.Background(), "a", "spec", nil, tr.provision("a")); err != nil {
		t.Fatalf("the id was never provisioned, so it may start again: %v", err)
	}
	r.CloseAll()
}

func TestCloseReturnsOnlyOnceTheSessionIsReleasedAlsoForTheCloseThatRaced(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	if _, err := r.Start(context.Background(), "a", "spec", nil, tr.provision("a")); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.Close("a")
			tr.allClosed(t) // whoever returns, the cluster is already released
		}()
	}
	wg.Wait()
}

// Whatever order starts and closes of one id arrive in, no session outlives the close, and no start
// succeeds once a close has returned.
func TestStartAndCloseRacingInAnyOrderNeverLeakASession(t *testing.T) {
	for i := 0; i < 60; i++ {
		r, tr := NewRegistry(0), &tracker{}
		id := fmt.Sprintf("s%d", i)
		var closedReturned atomic.Bool
		var wg sync.WaitGroup
		for j := 0; j < 4; j++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				time.Sleep(time.Duration(rand.Intn(300)) * time.Microsecond)
				afterClose := closedReturned.Load()
				_, err := r.Start(context.Background(), id, "spec", "conn", tr.provision(id))
				if afterClose && err == nil {
					t.Errorf("a start that began after a close returned must not succeed")
				}
			}()
			go func() {
				defer wg.Done()
				time.Sleep(time.Duration(rand.Intn(300)) * time.Microsecond)
				r.Close(id)
				closedReturned.Store(true)
			}()
		}
		wg.Wait()
		r.Close(id)
		tr.allClosed(t)
		if r.Open() != 0 {
			t.Fatalf("iteration %d: %d sessions still open", i, r.Open())
		}
	}
}

func TestEndingAConnectionReleasesItsSessionsAndOnlyThose(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	mine, theirs := new(int), new(int)
	a, _ := r.Start(context.Background(), "a", "spec", mine, tr.provision("a"))
	b, _ := r.Start(context.Background(), "b", "spec", theirs, tr.provision("b"))

	r.ConnectionClosed(mine)

	if !a.Closed() || b.Closed() {
		t.Fatalf("only the sessions of the lost connection are released: a closed=%v b closed=%v", a.Closed(), b.Closed())
	}
	if _, err := r.Start(context.Background(), "a", "spec", theirs, tr.provision("a")); !errors.Is(err, ErrAborted) {
		t.Fatalf("a released id is never started again, got %v", err)
	}
	r.CloseAll()
	tr.allClosed(t)
}

func TestWhenTooManyClosedIdsAreRememberedNewOnesAreRefusedAndOldOnesStayClosed(t *testing.T) {
	r, tr := NewRegistry(2), &tracker{}
	r.Close("x")
	r.Close("y")
	live, err := r.Start(context.Background(), "z", "spec", nil, tr.provision("z"))
	if !errors.Is(err, ErrExhausted) || live != nil {
		t.Fatalf("a new id must be refused past the bound, not admitted at the cost of forgetting: %v", err)
	}
	if _, err := r.Start(context.Background(), "x", "spec", nil, tr.provision("x")); !errors.Is(err, ErrAborted) {
		t.Fatalf("a remembered id stays closed, got %v", err)
	}
	if tr.count.Load() != 0 {
		t.Fatal("nothing may be provisioned")
	}
}

func TestAStartWhoseCallerIsAlreadyGoneLeavesNoSessionBehind(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the control connection ended while the call was being admitted

	_, err := r.Start(ctx, "a", "spec", nil, tr.provision("a"))

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the cancellation, got %v", err)
	}
	tr.allClosed(t)
	if r.Open() != 0 {
		t.Fatal("nobody can release a session started for a caller that is gone, so none may remain")
	}
}

func TestClosingIdsThatNeverExistedCannotGrowTheRememberedSetWithoutBound(t *testing.T) {
	r, tr := NewRegistry(3), &tracker{}
	for i := 0; i < 50; i++ {
		r.Close(fmt.Sprintf("never-%d", i))
	}

	r.mu.Lock()
	remembered := len(r.closedID)
	r.mu.Unlock()
	if remembered > 3 {
		t.Fatalf("the remembered set must stay within its limit of 3, it holds %d", remembered)
	}
	// Every id the registry has not seen is still refused, remembered or not, so none can be started late.
	for i := 0; i < 50; i++ {
		_, err := r.Start(context.Background(), fmt.Sprintf("never-%d", i), "spec", nil, tr.provision("x"))
		if !errors.Is(err, ErrAborted) && !errors.Is(err, ErrExhausted) {
			t.Fatalf("a late start of never-%d must be refused, got %v", i, err)
		}
	}
	if tr.count.Load() != 0 {
		t.Fatalf("nothing may be provisioned, %d were", tr.count.Load())
	}
}

func TestASessionStillClosesAndIsRememberedWhenTheRegistryIsSaturated(t *testing.T) {
	r, tr := NewRegistry(1), &tracker{}
	live, err := r.Start(context.Background(), "live", "spec", nil, tr.provision("live"))
	if err != nil {
		t.Fatal(err)
	}
	r.Close("never-1") // fills the limit

	r.Close("live")

	if !live.Closed() {
		t.Fatal("a live session is released whatever the registry remembers")
	}
	if _, err := r.Start(context.Background(), "live", "spec", nil, tr.provision("live")); !errors.Is(err, ErrAborted) && !errors.Is(err, ErrExhausted) {
		t.Fatalf("a closed session is never restarted, got %v", err)
	}
}

func TestManyAdmittedSessionsThatCloseCannotExceedTheRememberedLimitAndNoneRestarts(t *testing.T) {
	const limit, sessions = 2, 20
	r, tr := NewRegistry(limit), &tracker{}
	ids := make([]string, sessions)
	for i := range ids {
		ids[i] = fmt.Sprintf("s%d", i)
		// All are admitted while nothing is remembered yet.
		if _, err := r.Start(context.Background(), ids[i], "spec", nil, tr.provision(ids[i])); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range ids {
		r.Close(id)
	}

	r.mu.Lock()
	remembered := len(r.closedID)
	r.mu.Unlock()
	if remembered > limit {
		t.Fatalf("the remembered set must stay within %d after %d sessions closed, it holds %d", limit, sessions, remembered)
	}
	tr.allClosed(t)
	provisioned := tr.count.Load()
	for _, id := range ids {
		_, err := r.Start(context.Background(), id, "spec", nil, tr.provision(id))
		if !errors.Is(err, ErrAborted) && !errors.Is(err, ErrExhausted) {
			t.Fatalf("a late start of the closed session %s must be refused, got %v", id, err)
		}
	}
	if tr.count.Load() != provisioned {
		t.Fatal("no late start may provision anything")
	}
}

func TestADuplicateStartFromAnotherConnectionIsRefusedNotAnOwnershipTransfer(t *testing.T) {
	r, tr := NewRegistry(0), &tracker{}
	a, b := new(int), new(int)
	first, err := r.Start(context.Background(), "s", "spec", a, tr.provision("s"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := r.Start(context.Background(), "s", "spec", b, tr.provision("s")); !errors.Is(err, ErrOwnedElsewhere) {
		t.Fatalf("another connection must not be told it has the session, got %v", err)
	}
	if again, err := r.Start(context.Background(), "s", "spec", a, tr.provision("s")); err != nil || again != first {
		t.Fatalf("the owner may still retry idempotently: %v", err)
	}
	r.ConnectionClosed(a)
	if !first.Closed() {
		t.Fatal("the owner's connection ending releases its session")
	}
}
