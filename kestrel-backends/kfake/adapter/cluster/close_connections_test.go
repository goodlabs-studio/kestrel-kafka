// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// closeLog records every close with its connection, reason and cause.
type closeLog struct {
	mu      sync.Mutex
	entries []closeEntry
	wake    chan struct{} // closed, and replaced, by every recorded close: awaitClosed sleeps on it
}

type closeEntry struct {
	connection string
	reason     CloseReason
}

func (*closeLog) ResponseWritten(string, string, *int16, *ResponseErrors, int, uint64) {}
func (*closeLog) ConnectionStalled(string, string, uint64)                             {}
func (*closeLog) Defect(error)                                                         {}
func (l *closeLog) ConnectionClosed(_, connection string, r CloseReason, _ uint64) {
	l.mu.Lock()
	l.entries = append(l.entries, closeEntry{connection, r})
	if l.wake != nil {
		close(l.wake)
	}
	l.wake = make(chan struct{})
	l.mu.Unlock()
}

// awaitClosed returns once at least n closes are recorded. It is woken by the closes themselves, and has no deadline of its own:
// the test binary's is the bound, so a close that never comes fails the run instead of being guessed at with a duration.
func (l *closeLog) awaitClosed(n int) {
	for {
		l.mu.Lock()
		have := len(l.entries)
		if l.wake == nil {
			l.wake = make(chan struct{})
		}
		wake := l.wake
		l.mu.Unlock()
		if have >= n {
			return
		}
		<-wake
	}
}

func (l *closeLog) snapshot() []closeEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]closeEntry(nil), l.entries...)
}

func portOfAddr(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// apiVersionsRoundTrip sends ApiVersions v0 on conn and reports whether a complete answer came back.
func apiVersionsRoundTrip(conn net.Conn) bool {
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	frame := []byte{0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 7, 0xff, 0xff}
	if _, err := conn.Write(frame); err != nil {
		return false
	}
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		return false
	}
	size := int(head[0])<<24 | int(head[1])<<16 | int(head[2])<<8 | int(head[3])
	_, err := io.ReadFull(conn, make([]byte, size))
	return err == nil
}

func dialServed(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if !apiVersionsRoundTrip(conn) {
		t.Fatalf("the broker at %s must serve a new connection", addr)
	}
	return conn
}

// Given connections to two brokers, when the connections of one are closed, then they end with exactly one close each saying
// CloseConnectionsClosed, the other broker's connection is untouched, the broker is still a member and available (a connection
// dialled at once is served at the same endpoint), and the accounting shows nothing rejected.
func TestClosingABrokersConnectionsEndsOnlyItsOwnKeepsItAvailableAndRecordsOneCloseEach(t *testing.T) {
	c := start(t, 2, Endpoints{})
	log := &closeLog{}
	c.Transport().Observe(log)
	addrs := c.Addrs()

	a1, a2 := dialServed(t, addrs[0]), dialServed(t, addrs[0])
	other := dialServed(t, addrs[1])
	port0 := portOfAddr(t, addrs[0])
	before := c.Transport().ConnectionStats(port0)
	if before.Open != 2 {
		t.Fatalf("two connections are open on broker 0: %+v", before)
	}

	if err := c.CloseBrokerConnections(0); err != nil {
		t.Fatal(err)
	}

	if got := c.Transport().ConnectionStats(port0); got.Open != 0 || got.Rejected != 0 || got.Accepted != before.Accepted {
		t.Fatalf("completion means closed locally; nothing was rejected, nothing un-accepted: before %+v, after %+v", before, got)
	}
	for i, conn := range []net.Conn{a1, a2} {
		if apiVersionsRoundTrip(conn) {
			t.Fatalf("connection %d of the closed broker still serves", i)
		}
	}
	if !apiVersionsRoundTrip(other) {
		t.Fatal("a connection to another broker is untouched")
	}
	fresh := dialServed(t, addrs[0])
	_ = fresh
	if got := c.Transport().ConnectionStats(port0); got.Rejected != 0 || got.Accepted != before.Accepted+1 || got.Open != 1 {
		t.Fatalf("the broker stayed available: the new connection is Accepted, none Rejected: %+v", got)
	}
	if got := len(c.Addrs()); got != 2 {
		t.Fatalf("membership is unchanged: %d addresses", got)
	}

	closed := map[string]int{}
	for _, e := range log.snapshot() {
		if e.reason != CloseConnectionsClosed {
			t.Fatalf("every close the mutation caused says so, nothing else closed: %v", log.snapshot())
		}
		closed[e.connection]++
	}
	if len(closed) != 2 {
		t.Fatalf("exactly the two connections admitted on broker 0: %v", closed)
	}
	for id, n := range closed {
		if n != 1 {
			t.Fatalf("connection %s reported %d closes, want 1", id, n)
		}
	}
}

// A broker the cluster does not have is an error and changes nothing, never a no-op; so is a released cluster.
func TestClosingTheConnectionsOfAnUnknownBrokerIsAnError(t *testing.T) {
	c := start(t, 2, Endpoints{})
	conn := dialServed(t, c.Addrs()[0])
	if err := c.CloseBrokerConnections(7); !errors.Is(err, ErrNotFound) {
		t.Fatalf("an unknown broker is not found: %v", err)
	}
	if !apiVersionsRoundTrip(conn) {
		t.Fatal("a refused mutation closed a connection")
	}
}

// A connection something else was already closing keeps that cause: it is not attributed to the mutation.
func TestAConnectionAlreadyBeingClosedKeepsItsOwnCause(t *testing.T) {
	tr := newTransport()
	log := &closeLog{}
	tr.Observe(log)
	tc := observedConn(t, tr)
	tc.port = "p"
	_ = tc.closeBecause(&closeCause{reason: CloseFault})

	if err := tr.CloseConnections("p"); err != nil {
		t.Fatal(err)
	}
	entries := log.snapshot()
	if len(entries) != 1 || entries[0].reason != CloseFault {
		t.Fatalf("the connection keeps the cause it was being closed for, once: %v", entries)
	}
}

// A hold on a connection the mutation closed is discarded exactly as for a lost connection: its loss signal closes.
func TestAHoldOnAConnectionTheMutationClosedIsLost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&defects{})
		held, kept := observedConn(t, tr), observedConn(t, tr)
		held.port, kept.port = "p", "q"
		held.lost, kept.lost = make(chan struct{}), make(chan struct{})
		held.collect(produceFrame(1, "held"))
		stageOnAndBind(tr, held, produceRequest("held"), "req-1")
		target, err := tr.HoldTarget("req-1")
		if err != nil {
			t.Fatal(err)
		}
		if isClosed(target.Lost) {
			t.Fatal("a live connection is not lost")
		}
		if err := tr.CloseConnections("p"); err != nil {
			t.Fatal(err)
		}
		awaitClosed(t, target.Lost, "the loss of the connection the mutation closed")
		synctest.Wait()
		if isClosed(kept.lost) {
			t.Fatal("a connection of another listener is not lost")
		}
	})
}

// Whatever the interleaving of accepts and the mutation, no connection admitted before the call began survives it: each is
// closed by the call, and a connection that is open when it returns was admitted after it started. Run under -race.
//
// After each round the test waits, on the closes themselves, for every connection of the round to be closed, so each round starts with
// no close in progress.
//
// dial opens a connection to addr; the sleeps are the pace of the load that the calls are interleaved with, not a wait for anything:
// the loops are started, and the first connection of each attempted, before the first call is made (signalled, not slept for).
// Over real TCP they stay real because the interleaving of the accepts with the calls is the operating system's, which is what that
// run exists to cross; in the bubble they are virtual pauses that let the clock move.
func noConnectionAdmittedBeforeTheCallEscapes(t *testing.T, c *Cluster, dial func(addr string) (net.Conn, error)) {
	t.Helper()
	closes := &closeLog{}
	c.Transport().Observe(closes)
	addr := c.Addrs()[0]
	port := portOfAddr(t, addr)
	tr := c.Transport()

	number := func(id string) uint64 {
		n, err := strconv.ParseUint(strings.TrimPrefix(id, "conn-"), 10, 64)
		if err != nil {
			t.Fatalf("a connection id is conn-N: %q", id)
		}
		return n
	}

	// dialed counts the connections that were opened, over every round: each is admitted, and closes exactly once.
	var dialed atomic.Int64
	// quiesce waits until every connection opened so far is closed, so that no close that began in an earlier round (the clients of
	// that round closing theirs, which the broker notices when it reads the end of the stream) is still in progress when the next
	// round's calls take their snapshots. It is woken by the closes and by connections leaving the live set, never by a duration.
	quiesce := func() {
		closes.awaitClosed(int(dialed.Load()))
		for {
			tr.mu.Lock()
			live := false
			for conn := range tr.conns {
				if conn.port == port {
					live = true
					break
				}
			}
			wake := tr.goneWake
			tr.mu.Unlock()
			if !live {
				return
			}
			<-wake
		}
	}

	for round := 0; round < 8; round++ {
		var stop atomic.Bool
		var wg sync.WaitGroup
		started := make(chan struct{}, 16)
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var held []net.Conn
				defer func() {
					for _, conn := range held {
						_ = conn.Close()
					}
				}()
				first := true
				for !stop.Load() {
					if conn, err := dial(addr); err == nil {
						held = append(held, conn)
						dialed.Add(1)
					}
					if first {
						first = false
						started <- struct{}{}
					}
					time.Sleep(time.Millisecond)
				}
			}()
		}
		for i := 0; i < 16; i++ {
			<-started
		}
		for call := 0; call < 5; call++ {
			tr.mu.Lock()
			begun := tr.nextConn // every id up to here was admitted before the call began
			tr.mu.Unlock()
			if err := c.CloseBrokerConnections(0); err != nil {
				t.Fatal(err)
			}
			tr.mu.Lock()
			for conn := range tr.conns {
				if conn.port == port && conn.observed && number(conn.id) <= begun {
					tr.mu.Unlock()
					t.Fatalf("round %d call %d: %s was admitted before the call began and survived it", round, call, conn.id)
				}
			}
			tr.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
		}
		stop.Store(true)
		wg.Wait()
		quiesce()
	}
	closedByTheCalls := 0
	for _, e := range closes.snapshot() {
		if e.reason == CloseConnectionsClosed {
			closedByTheCalls++
		}
	}
	if closedByTheCalls == 0 {
		t.Fatal("the calls closed no connection at all, so that none escaped them says nothing")
	}
}

// Over real TCP sockets: the accepts the calls race are the operating system's.
func TestNoConnectionAdmittedBeforeTheCallEscapesWhateverTheInterleaving(t *testing.T) {
	c := start(t, 1, Endpoints{})
	noConnectionAdmittedBeforeTheCallEscapes(t, c, func(addr string) (net.Conn, error) {
		return net.DialTimeout("tcp", addr, time.Second)
	})
}

// Over the in-memory network inside a synctest bubble: the same race on virtual time, where nothing in the schedule is the wall
// clock's, and which also fails if any connection or goroutine is left behind when the bubble ends.
func TestNoConnectionAdmittedBeforeTheCallEscapesWhateverTheInterleavingOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, network := startVirtual(t, Spec{Brokers: 1})
		noConnectionAdmittedBeforeTheCallEscapes(t, c, func(addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			return network.DialContext(ctx, "tcp", addr)
		})
	})
}
