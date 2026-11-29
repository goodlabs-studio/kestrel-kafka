// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// slowCloseConn is a connection whose close does not return until released: the stand-in for a connection that something else
// is in the middle of closing when a transition looks for it, which the transition waits for, but not forever.
type slowCloseConn struct {
	net.Conn
	release chan struct{}
}

func (s *slowCloseConn) Close() error {
	<-s.release
	return s.Conn.Close()
}

// closingSlowly returns an observed connection on port whose close has started and is held open by the returned release, and
// the transport it is live in. The close that started is the "something else" of a transition's barrier.
func closingSlowly(t *testing.T, tr *Transport, port string) (*tconn, func()) {
	t.Helper()
	near, far := net.Pipe()
	t.Cleanup(func() { _ = far.Close() })
	slow := &slowCloseConn{Conn: near, release: make(chan struct{})}
	tc := &tconn{Conn: slow, t: tr, observed: true, port: port, id: tr.mintConnectionID(), lost: make(chan struct{})}
	tr.mu.Lock()
	tr.conns[tc] = struct{}{}
	tr.mu.Unlock()
	go func() { _ = tc.closeBecause(&closeCause{reason: CloseFault}) }()
	synctest.Wait() // the first closer has marked the connection closed and is inside its Conn.Close
	var once bool
	release := func() {
		if !once {
			once = true
			close(slow.release)
		}
	}
	t.Cleanup(release)
	return tc, release
}

// A transition waits for a connection that something else was already closing, and returns the moment that close ends: not a
// poll interval later. It runs in a synctest bubble, so "the moment" is asserted as zero elapsed virtual time.
func TestATransitionReturnsAtTheMomentTheConnectionItWaitsForIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&closeLog{})
		_, release := closingSlowly(t, tr, "p")

		start := time.Now()
		var got error
		done := make(chan struct{})
		go func() { got = tr.SetAvailability("p", Unavailable); close(done) }()

		time.Sleep(2*time.Second + 3*time.Nanosecond) // an arbitrary instant inside the barrier, not on a millisecond
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the transition returned while a connection of the broker was still closing")
		default:
		}

		release()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the transition did not return once the last connection was gone")
		}
		if got != nil {
			t.Fatalf("every connection is gone: %v", got)
		}
		if elapsed := time.Since(start); elapsed != 2*time.Second+3*time.Nanosecond {
			t.Fatalf("the transition returned %v after the connection left, want at that instant", elapsed-(2*time.Second+3*time.Nanosecond))
		}
	})
}

// The wait is bounded by availabilityBarrier, exactly: still waiting one nanosecond before it, an error at it, reported once
// and naming the port.
func TestATransitionGivesUpExactlyAtTheBarrierOnAConnectionThatNeverLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&closeLog{})
		closingSlowly(t, tr, "p")

		start := time.Now()
		var got error
		done := make(chan struct{})
		go func() { got = tr.CloseConnections("p"); close(done) }()

		time.Sleep(availabilityBarrier - time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the transition gave up before its barrier")
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the transition did not give up at its barrier")
		}
		if elapsed := time.Since(start); elapsed != availabilityBarrier {
			t.Fatalf("gave up after %v, want exactly %v", elapsed, availabilityBarrier)
		}
		if got == nil || !strings.Contains(got.Error(), "port p") || !strings.Contains(got.Error(), "still closing") {
			t.Fatalf("a connection still closing at the barrier is an error naming the port: %v", got)
		}
	})
}

// Only the connections the call is about are waited for: another broker's connection that is closing, and one admitted after the
// snapshot, do not hold the transition, and a connection of a transition's port that is not closing is closed by it.
func TestATransitionDoesNotWaitForAConnectionOfAnotherBroker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&closeLog{})
		closingSlowly(t, tr, "q") // another broker's, closing slowly for the whole test
		live := observedConn(t, tr)
		live.port = "p"

		start := time.Now()
		if err := tr.CloseConnections("p"); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("the call waited %v for a connection that is not its own", elapsed)
		}
		tr.mu.Lock()
		_, still := tr.conns[live]
		tr.mu.Unlock()
		if still {
			t.Fatal("the connection of the call's own port is closed when it returns")
		}

		// The gate transition waits for every connection of its port, and for no other broker's.
		start = time.Now()
		if err := tr.SetAvailability("p", Unavailable); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("the availability transition waited %v for a connection of another broker", elapsed)
		}
	})
}
