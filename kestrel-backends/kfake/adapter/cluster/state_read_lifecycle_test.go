package cluster

import (
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// R10 (pre-merge review of 2026-11-26): a state read that timed out, or that raced a shutdown, used to leave its goroutine blocked in kfake's
// administrative channel for good, and a read that lost the race answered as if the state were empty. The reads now end with the cluster
// that they ask, and say that it is gone.

// stopLoop ends kfake's request loop under the adapter, as a release of the cluster does at the instant a read has passed its own check:
// from then on nothing reads kfake's administrative channel.
func stopLoop(c *Cluster) { c.c.Close() }

// blockedInAdmin is how many goroutines are waiting on kfake's administrative channel.
func blockedInAdmin() int {
	buf := make([]byte, 1<<22)
	n := runtime.Stack(buf, true)
	count := 0
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "kfake.(*Cluster).admin(") {
			count++
		}
	}
	return count
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("%s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Given a cluster whose request loop has stopped, when state reads are made again and again, then none leaves a goroutine waiting on the
// loop, and each says that the cluster is gone (never an empty answer, never a timeout that leaves its goroutine behind).
func TestStateReadsOfAStoppedLoopLeaveNoGoroutineAndSayTheClusterIsGone(t *testing.T) {
	old := StateReadTimeout
	StateReadTimeout = 50 * time.Millisecond
	defer func() { StateReadTimeout = old }()
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	base := blockedInAdmin()
	stopLoop(c)
	for i := 0; i < 20; i++ {
		if _, err := c.GroupState("g"); !errors.Is(err, ErrClosed) {
			t.Fatalf("a read of a cluster whose loop has stopped says it is closed: %v", err)
		}
	}
	eventually(t, "the goroutines of the reads are still waiting on a loop that has stopped", func() bool { return blockedInAdmin() <= base })
}

// Given an administrative operation issued as the request loop stops, then the caller returns, and says the cluster is closed.
func TestAnAdministrativeOperationIssuedAtShutdownReturnsAndSaysClosed(t *testing.T) {
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	stopLoop(c)
	result := make(chan error, 1)
	go func() { result <- c.CreateTopic("pending", 1, nil) }()
	select {
	case err := <-result:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("an operation on a cluster whose loop has stopped says it is closed, not %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the administrative operation is still waiting for a request loop that has stopped")
	}
}

// Given a group that exists, when state reads race the release of the cluster, then each read either reads the group or says that the
// cluster is closed: none answers that the group does not exist, and none hangs.
func TestAStateReadConcurrentWithShutdownIsNeverAnEmptyAnswer(t *testing.T) {
	c, _ := joinedClassicGroup(t)
	var wg sync.WaitGroup
	results := make(chan error, 64)
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				g, err := c.GroupState("g")
				if err == nil && !g.Exists {
					results <- errors.New("a group that exists was reported as not existing")
					return
				}
				if err != nil {
					return
				}
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	c.Close()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		close(stop)
		t.Fatal("a state read is still waiting on a cluster that has been released")
	}
	close(stop)
	select {
	case err := <-results:
		t.Fatal(err)
	default:
	}
}

// Every native mutator, called after the request loop has stopped, says that it did not run: none returns success for a change that was not
// made (pre-merge review R10, the authoritative admin contract: executed, or ErrStopped which is ErrClosed here).
func TestEveryMutationOfAStoppedLoopErrorsAndNeverSucceedsSilently(t *testing.T) {
	c, err := Start(Spec{Brokers: 2, Major: 3, Minor: 7, Topics: []Topic{{Name: "t", Partitions: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	leader := c.c.LeaderFor("t", 0)
	stopLoop(c)
	other := (leader + 1) % 2
	for name, call := range map[string]func() error{
		"MoveLeader":         func() error { return c.MoveLeader("t", 0, other) },
		"MoveCoordinator":    func() error { _, _, err := c.MoveCoordinator(false, "g", -1); return err },
		"MoveTransactionCrd": func() error { _, _, err := c.MoveCoordinator(true, "x", -1); return err },
		"AdvanceLogStart":    func() error { return c.AdvanceLogStart("t", 0, 0) },
		"RehashCoordinators": c.RehashCoordinators,
		"CompactLogs":        c.CompactLogs,
		"SetFollowers":       func() error { return c.SetFollowers("t", 0, []int32{other}) },
		"CreateTopic":        func() error { return c.CreateTopic("n", 1, nil) },
		"DeleteTopic":        func() error { return c.DeleteTopic("t") },
	} {
		done := make(chan error, 1)
		go func() { done <- call() }()
		select {
		case err := <-done:
			if !errors.Is(err, ErrClosed) {
				t.Errorf("%s on a stopped loop: %v, want ErrClosed (not executed)", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("%s still waits for a loop that has stopped", name)
		}
	}
}

// Given a loop that is alive but does not answer, reads of broker state do not accumulate: only MaxPendingStateReads can wait for it, and the
// next reads are refused as unavailable without starting any work. (The stall is the reads' own slots held, which is what a loop that does not
// answer does to them: kfake cannot cancel a call it has not taken.)
func TestReadsWaitingForAStalledLoopAreBoundedAndDoNotAccumulate(t *testing.T) {
	old := StateReadTimeout
	StateReadTimeout = 30 * time.Millisecond
	defer func() { StateReadTimeout = old }()
	c, err := Start(Spec{Brokers: 1, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 0; i < MaxPendingStateReads; i++ {
		c.readSlots <- struct{}{}
	}
	before := runtime.NumGoroutine()
	for i := 0; i < 200; i++ {
		if _, err := c.GroupState("g"); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("a read that cannot be admitted is unavailable: %v", err)
		}
	}
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("repeated timed-out reads accumulated goroutines: %d before, %d after", before, after)
	}
	for i := 0; i < MaxPendingStateReads; i++ {
		<-c.readSlots
	}
	if _, err := c.GroupState("g"); err != nil {
		t.Fatalf("once the loop answers, reads are admitted again: %v", err)
	}
}
