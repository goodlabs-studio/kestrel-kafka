// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

// Given a cluster whose request loop has stopped, when state reads are made again and again, then none leaves a goroutine waiting on the
// loop, and each says that the cluster is gone (never an empty answer, never a timeout that leaves its goroutine behind).
//
// It runs in a synctest bubble over the in-memory network: once every goroutine that can run has run, a read that left its goroutine
// on the stopped loop is still there to be counted (no polling), and no read waited out its timeout (no virtual time passed).
func TestStateReadsOfAStoppedLoopLeaveNoGoroutineAndSayTheClusterIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := StateReadTimeout
		StateReadTimeout = 50 * time.Millisecond
		defer func() { StateReadTimeout = old }()
		c, _ := startVirtual(t, Spec{Brokers: 1})
		synctest.Wait()
		base := blockedInAdmin()
		stopLoop(c)
		start := time.Now()
		for i := 0; i < 20; i++ {
			if _, err := c.GroupState("g"); !errors.Is(err, ErrClosed) {
				t.Fatalf("a read of a cluster whose loop has stopped says it is closed: %v", err)
			}
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("the reads took %v: a read of a stopped loop says so at once, it does not wait out its timeout", elapsed)
		}
		synctest.Wait()
		if n := blockedInAdmin(); n > base {
			t.Fatalf("%d goroutines of the reads are still waiting on a loop that has stopped (%d before)", n, base)
		}
	})
}

// Given an administrative operation issued as the request loop stops, then the caller returns, and says the cluster is closed.
func TestAnAdministrativeOperationIssuedAtShutdownReturnsAndSaysClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := startVirtual(t, Spec{Brokers: 1})
		stopLoop(c)
		result := make(chan error, 1)
		go func() { result <- c.CreateTopic("pending", 1, nil) }()
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, ErrClosed) {
				t.Fatalf("an operation on a cluster whose loop has stopped says it is closed, not %v", err)
			}
		default:
			t.Fatal("the administrative operation is still waiting for a request loop that has stopped")
		}
	})
}

// Given a group that exists, when state reads race the release of the cluster, then each read either reads the group or says that the
// cluster is closed: none answers that the group does not exist, and none hangs.
//
// The readers are warm (each has read the group at least once) when the release starts, which is waited for by their own signal, not by a
// sleep; and "none hangs" is every goroutine of the bubble having ended, which a hung reader would fail as a deadlock.
func TestAStateReadConcurrentWithShutdownIsNeverAnEmptyAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _ := joinedClassicGroup(t)
		var wg sync.WaitGroup
		var empty atomic.Bool
		stop := make(chan struct{})
		warm := make(chan struct{}, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				first := true
				for {
					select {
					case <-stop:
						return
					default:
					}
					g, err := c.GroupState("g")
					if err == nil && !g.Exists {
						empty.Store(true)
						return
					}
					if err != nil {
						if first {
							warm <- struct{}{}
						}
						return
					}
					if first {
						first = false
						warm <- struct{}{}
					}
				}
			}()
		}
		for i := 0; i < 8; i++ {
			<-warm
		}
		c.Close()
		wg.Wait() // a state read still waiting on a cluster that has been released would never return: the bubble would deadlock
		close(stop)
		if empty.Load() {
			t.Fatal("a group that exists was reported as not existing")
		}
	})
}

// Every native mutator, called after the request loop has stopped, says that it did not run: none returns success for a change that was not
// made (pre-merge review R10, the authoritative admin contract: executed, or ErrStopped which is ErrClosed here).
func TestEveryMutationOfAStoppedLoopErrorsAndNeverSucceedsSilently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := startVirtual(t, Spec{Brokers: 2, Topics: []Topic{{Name: "t", Partitions: 1}}})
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
			synctest.Wait()
			select {
			case err := <-done:
				if !errors.Is(err, ErrClosed) {
					t.Errorf("%s on a stopped loop: %v, want ErrClosed (not executed)", name, err)
				}
			default:
				t.Errorf("%s still waits for a loop that has stopped", name)
			}
		}
	})
}

// Given a loop that is alive but does not answer, reads of broker state do not accumulate: only MaxPendingStateReads can wait for it, and the
// next reads are refused as unavailable without starting any work. (The stall is the reads' own slots held, which is what a loop that does not
// answer does to them: kfake cannot cancel a call it has not taken.)
//
// It runs in a synctest bubble: a refused read ends exactly StateReadTimeout after it began (one nanosecond earlier it is still waiting
// for a slot), and 200 of them cost no wall time.
func TestReadsWaitingForAStalledLoopAreBoundedAndDoNotAccumulate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := StateReadTimeout
		const timeout = 30 * time.Millisecond
		StateReadTimeout = timeout
		defer func() { StateReadTimeout = old }()
		c, _ := startVirtual(t, Spec{Brokers: 1})
		for i := 0; i < MaxPendingStateReads; i++ {
			c.readSlots <- struct{}{}
		}
		synctest.Wait()

		// The boundary of one read: waiting one nanosecond before the timeout, refused at it, once.
		result := make(chan error, 1)
		go func() { _, err := c.GroupState("g"); result <- err }()
		time.Sleep(timeout - time.Nanosecond)
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("a read that cannot be admitted gave up before its timeout: %v", err)
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("a read that cannot be admitted is unavailable: %v", err)
			}
		default:
			t.Fatal("a read that cannot be admitted did not give up at its timeout")
		}

		before := runtime.NumGoroutine()
		start := time.Now()
		for i := 0; i < 200; i++ {
			if _, err := c.GroupState("g"); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("a read that cannot be admitted is unavailable: %v", err)
			}
		}
		if elapsed := time.Since(start); elapsed != 200*timeout {
			t.Fatalf("200 refused reads took %v, want exactly %v", elapsed, 200*timeout)
		}
		synctest.Wait()
		if after := runtime.NumGoroutine(); after > before+2 {
			t.Fatalf("repeated timed-out reads accumulated goroutines: %d before, %d after", before, after)
		}
		for i := 0; i < MaxPendingStateReads; i++ {
			<-c.readSlots
		}
		if _, err := c.GroupState("g"); err != nil {
			t.Fatalf("once the loop answers, reads are admitted again: %v", err)
		}
	})
}
