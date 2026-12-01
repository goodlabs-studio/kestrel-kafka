// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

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

// closeAll closes every session provisioned, whatever a failed assertion left running: a bubble does not end while a
// cluster it started is still serving.
func (tr *tracker) closeAll() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, s := range tr.sessions {
		s.Close()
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
	// The bubble holds the starts parked while the first is provisioning: once every goroutine is blocked, all
	// eight have reached the registry. Provisioning itself (a real cluster, with sockets) runs after the gate
	// opens and is awaited with plain channel receives.
	synctest.Test(t, func(t *testing.T) {
		r, tr := NewRegistry(0), &tracker{}
		gate := make(chan struct{})
		slow := func() (*Session, error) { <-gate; return tr.provision("a")() }

		var wg sync.WaitGroup
		var openGate sync.Once
		// A failed assertion must not strand the starts parked on the gate; the sessions are closed after they ended.
		defer func() { openGate.Do(func() { close(gate) }); wg.Wait(); tr.closeAll() }()
		var returned atomic.Int32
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
				returned.Add(1)
			}()
		}
		synctest.Wait() // every start is at the registry: the first provisioning, the others waiting for it
		if n := returned.Load(); n != 0 {
			t.Fatalf("%d starts returned while the first was still provisioning", n)
		}
		openGate.Do(func() { close(gate) })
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
	})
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
	synctest.Test(t, func(t *testing.T) {
		r, tr := NewRegistry(0), &tracker{}
		gate := make(chan struct{})
		slow := func() (*Session, error) { <-gate; return tr.provision("a")() }
		startResult := make(chan error, 1)
		closed := make(chan struct{})
		var openGate sync.Once
		// A failed assertion must not strand the start and the close; the sessions are closed after they ended.
		defer func() { openGate.Do(func() { close(gate) }); <-startResult; <-closed; tr.closeAll() }()
		go func() {
			_, err := r.Start(context.Background(), "a", "spec", nil, slow)
			startResult <- err
		}()
		synctest.Wait() // the start is provisioning, parked on the gate

		go func() { r.Close("a"); close(closed) }()
		synctest.Wait() // the close has marked the entry and waits for the start to finish
		select {
		case <-closed:
			t.Fatal("Close must not return while the start is still provisioning: it has nothing to release yet")
		default:
		}
		openGate.Do(func() { close(gate) })
		<-closed

		err := <-startResult
		startResult <- err // for the deferred drain
		if !errors.Is(err, ErrAborted) {
			t.Fatalf("the start must be told it was abandoned, got %v", err)
		}
		tr.allClosed(t)
		if r.Open() != 0 {
			t.Fatalf("nothing may remain, %d sessions are open", r.Open())
		}
	})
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
// succeeds once a close has returned. The interleaving is varied by how many times each racer yields the processor
// before it acts, drawn from a generator seeded by the iteration: the variation is in the schedule, never in elapsed
// time. This stays outside a bubble: it provisions real clusters, whose sockets cannot be in one.
func TestStartAndCloseRacingInAnyOrderNeverLeakASession(t *testing.T) {
	for i := 0; i < 60; i++ {
		r, tr := NewRegistry(0), &tracker{}
		id := fmt.Sprintf("s%d", i)
		rng := rand.New(rand.NewPCG(uint64(i), 1))
		var closedReturned atomic.Bool
		var wg sync.WaitGroup
		begin := make(chan struct{})
		for j := 0; j < 4; j++ {
			startYields, closeYields := rng.IntN(40), rng.IntN(40)
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-begin
				for range startYields {
					runtime.Gosched()
				}
				afterClose := closedReturned.Load()
				_, err := r.Start(context.Background(), id, "spec", "conn", tr.provision(id))
				if afterClose && err == nil {
					t.Errorf("a start that began after a close returned must not succeed")
				}
			}()
			go func() {
				defer wg.Done()
				<-begin
				for range closeYields {
					runtime.Gosched()
				}
				r.Close(id)
				closedReturned.Store(true)
			}()
		}
		close(begin)
		wg.Wait()
		r.Close(id)
		tr.allClosed(t)
		if r.Open() != 0 {
			t.Fatalf("iteration %d: %d sessions still open", i, r.Open())
		}
	}
}

// Given shutdown, a new id cannot admit a new cluster after the close snapshot.
func TestRegistryShutdownSealsAdmission(t *testing.T) {
	r := NewRegistry(0)
	r.CloseAll()
	_, err := r.Start(context.Background(), "new", "spec", "conn", func() (*Session, error) {
		t.Fatal("shutdown admitted provisioning")
		return nil, nil
	})
	if !errors.Is(err, ErrAborted) {
		t.Fatalf("got %v, want aborted", err)
	}
}
