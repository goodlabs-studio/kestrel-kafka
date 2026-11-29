// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// The rest of what a stall owes (stall.go), at the exact instants it owes it. Each test runs the real wrapper over an in-memory
// pipe inside a synctest bubble: time is virtual, so a bound is asserted to the nanosecond (held one nanosecond before it,
// released at it, once) and no sleep waits for another goroutine.

// arrival is bytes the far end of the pipe read, and when.
type arrival struct {
	data []byte
	at   time.Time
}

// collectArrivals reads client until it is closed and reports each read.
func collectArrivals(client net.Conn) <-chan arrival {
	out := make(chan arrival, 64)
	go func() {
		defer close(out)
		buf := make([]byte, 64)
		for {
			n, err := client.Read(buf)
			if n > 0 {
				out <- arrival{append([]byte(nil), buf[:n]...), time.Now()}
			}
			if err != nil {
				return
			}
		}
	}()
	return out
}

func drain(ch <-chan arrival) []arrival {
	var got []arrival
	for {
		select {
		case a, ok := <-ch:
			if !ok {
				return got
			}
			got = append(got, a)
		default:
			return got
		}
	}
}

// An output stall lets the declared bytes through at once, holds the rest back, and its bound counts from the moment the write
// reached the boundary: the held bytes are released at that bound exactly, once, and arrive whole and in order.
func TestOutputStallHoldsTheRestUntilItsBoundCountedFromTheWriteThatReachedIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 250 * time.Millisecond
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: &Transport{}, lost: make(chan struct{})}
		tc.stall.Store(newConnStall(StallSpec{InputAfter: -1, OutputAfter: 4, Bound: bound}))
		defer tc.stall.Load().stop()
		arrivals := collectArrivals(client)

		// A write that stays inside the boundary holds nothing back, so it does not start the bound however long the connection then
		// stays quiet.
		if _, err := tc.Write([]byte("ab")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * bound)
		synctest.Wait()
		if got := drain(arrivals); len(got) != 1 || string(got[0].data) != "ab" {
			t.Fatalf("the write inside the boundary arrives at once: %+v", got)
		}

		wrote := make(chan time.Time, 1)
		start := time.Now()
		go func() {
			n, err := tc.Write([]byte("0123456789"))
			if n != 10 || err != nil {
				t.Errorf("write = %d, %v; want the whole write once released", n, err)
			}
			wrote <- time.Now()
		}()
		synctest.Wait()
		got := drain(arrivals)
		if len(got) != 1 || string(got[0].data) != "01" || !got[0].at.Equal(start) {
			t.Fatalf("the bytes before the boundary arrive at once and alone: %+v", got)
		}

		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if got := drain(arrivals); len(got) != 0 {
			t.Fatalf("held bytes arrived before the bound: %+v", got)
		}
		select {
		case <-wrote:
			t.Fatal("the write returned before the bound")
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case at := <-wrote:
			if at.Sub(start) != bound {
				t.Fatalf("the write returned after %v, want the bound %v", at.Sub(start), bound)
			}
		default:
			t.Fatal("the stall was not released at its bound")
		}
		got = drain(arrivals)
		if len(got) != 1 || string(got[0].data) != "23456789" || got[0].at.Sub(start) != bound {
			t.Fatalf("the rest arrives once, whole, at the bound: %+v", got)
		}
		// Once released it stays released: later writes are not held, closing the connection releases nothing a second time, and the
		// passing of the bound again does nothing.
		time.Sleep(2 * bound)
		if _, err := tc.Write([]byte("tail")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := drain(arrivals); len(got) != 1 || string(got[0].data) != "tail" {
			t.Fatalf("a released stall holds nothing back: %+v", got)
		}
		_ = tc.Close() // releases again: the stall is resolved once, whichever of the bound and the close comes second
	})
}

// The connection being lost releases a stall before its bound, with the connection's error and no bytes handed on, and the bound
// that passes afterwards releases nothing a second time.
func TestAConnectionLostBeforeTheBoundEndsTheHeldWriteAtThatInstant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = time.Second
		const lostAfter = 400*time.Millisecond + 7*time.Nanosecond
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: &Transport{}, lost: make(chan struct{})}
		stall := newConnStall(StallSpec{InputAfter: -1, OutputAfter: 0, Bound: bound})
		tc.stall.Store(stall)
		defer stall.stop()
		arrivals := collectArrivals(client)

		type result struct {
			n   int
			err error
			at  time.Time
		}
		done := make(chan result, 1)
		start := time.Now()
		go func() {
			n, err := tc.Write([]byte("held"))
			done <- result{n, err, time.Now()}
		}()
		time.Sleep(lostAfter)
		synctest.Wait()
		select {
		case r := <-done:
			t.Fatalf("the write returned before the connection was lost: %+v", r)
		default:
		}

		tc.markLost()
		synctest.Wait()
		select {
		case r := <-done:
			if !errors.Is(r.err, net.ErrClosed) || r.n != 0 {
				t.Fatalf("a held write on a lost connection = %d, %v; want 0 and net.ErrClosed", r.n, r.err)
			}
			if r.at.Sub(start) != lostAfter {
				t.Fatalf("the write ended after %v, want the instant of the loss %v", r.at.Sub(start), lostAfter)
			}
		default:
			t.Fatal("the held write did not end when the connection was lost")
		}

		time.Sleep(2 * bound)
		synctest.Wait()
		if got := drain(arrivals); len(got) != 0 {
			t.Fatalf("a lost connection's bound handed bytes on: %+v", got)
		}
	})
}

// A paced write is in order and whole, in pieces a Gap apart, and the pacing's bound (counted from the first shaped write) ends it:
// what is left is then written at once.
func TestAPacedWriteArrivesInPiecesAGapApartAndTheBoundWritesTheRestAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gap = 10 * time.Millisecond
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: &Transport{}, lost: make(chan struct{})}
		stall := newConnStall(StallSpec{InputAfter: -1, OutputAfter: -1, Chunk: 3, Gap: gap, Bound: 25 * time.Millisecond})
		tc.stall.Store(stall)
		defer stall.stop()
		arrivals := collectArrivals(client)

		start := time.Now()
		done := make(chan time.Time, 1)
		go func() {
			if n, err := tc.Write([]byte("abcdefghijkl")); n != 12 || err != nil {
				t.Errorf("write = %d, %v", n, err)
			}
			done <- time.Now()
		}()
		synctest.Wait()
		// t=0: "abc"; t=10ms: "def"; t=20ms: "ghi"; the bound at t=25ms releases the pacing during the wait for the fourth, which
		// is then written with what is left, at once.
		time.Sleep(gap + 4*gap) // well past the end: everything has been written
		synctest.Wait()
		var data []byte
		var times []time.Duration
		for _, a := range drain(arrivals) {
			data = append(data, a.data...)
			times = append(times, a.at.Sub(start))
		}
		if string(data) != "abcdefghijkl" {
			t.Fatalf("a paced write is whole and in order: %q", data)
		}
		want := []time.Duration{0, gap, 2 * gap, 25 * time.Millisecond}
		if len(times) != len(want) {
			t.Fatalf("pieces arrived at %v, want at %v", times, want)
		}
		for i := range want {
			if times[i] != want[i] {
				t.Fatalf("pieces arrived at %v, want at %v", times, want)
			}
		}
		select {
		case at := <-done:
			if at.Sub(start) != 25*time.Millisecond {
				t.Fatalf("the paced write ended after %v, want at the bound", at.Sub(start))
			}
		default:
			t.Fatal("the paced write did not end")
		}
	})
}

// An input stall whose connection is lost before its bound ends the held read at that instant with the connection's error.
func TestAConnectionLostWhileInputIsHeldEndsTheReadAtThatInstant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = time.Second
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: &Transport{}, lost: make(chan struct{})}
		stall := newConnStall(StallSpec{InputAfter: 0, OutputAfter: -1, Bound: bound})
		tc.stall.Store(stall)
		defer stall.stop()

		type result struct {
			n   int
			err error
			at  time.Time
		}
		done := make(chan result, 1)
		go func() {
			n, err := tc.Read(make([]byte, 8))
			done <- result{n, err, time.Now()}
		}()
		synctest.Wait()
		if _, err := client.Write([]byte{9}); err != nil { // input is pending: the bound starts now
			t.Fatal(err)
		}
		start := time.Now()
		time.Sleep(bound / 2)
		synctest.Wait()
		tc.markLost()
		synctest.Wait()
		select {
		case r := <-done:
			if r.n != 0 || !errors.Is(r.err, net.ErrClosed) {
				t.Fatalf("a held read on a lost connection = %d, %v; want 0 and net.ErrClosed", r.n, r.err)
			}
			if r.at.Sub(start) != bound/2 {
				t.Fatalf("the read ended after %v, want the instant of the loss %v", r.at.Sub(start), bound/2)
			}
		default:
			t.Fatal("the held read did not end when the connection was lost")
		}
	})
}

// Disarming the rule that stalled a connection releases what it holds back at that instant, and the bound of the stall, which was
// still pending, releases nothing a second time when it passes.
func TestDisarmingAStallRuleReleasesTheHeldInputAtThatInstantAndTheBoundThenDoesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = time.Second
		const disarmAfter = 400*time.Millisecond + 3*time.Nanosecond
		tr := newTransport()
		tr.Observe(&defects{})
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: tr, observed: true, port: "p", id: tr.mintConnectionID(), lost: make(chan struct{})}
		tr.mu.Lock()
		tr.conns[tc] = struct{}{}
		tr.mu.Unlock()
		defer tc.Close()
		tr.ArmStallOn("rule", 1, 1, StallSpec{InputAfter: 0, OutputAfter: -1, Bound: bound}, "p", true)

		type result struct {
			n  int
			at time.Time
		}
		done := make(chan result, 1)
		go func() {
			n, _ := tc.Read(make([]byte, 8))
			done <- result{n, time.Now()}
		}()
		synctest.Wait()
		if _, err := client.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		time.Sleep(disarmAfter)
		synctest.Wait()
		select {
		case r := <-done:
			t.Fatalf("the read was released before the rule was disarmed: %+v", r)
		default:
		}

		if !tr.DisarmRefuse("rule") {
			t.Fatal("the rule is armed")
		}
		synctest.Wait()
		select {
		case r := <-done:
			if r.n != 1 || r.at.Sub(start) != disarmAfter {
				t.Fatalf("the read returned %d bytes after %v, want the held byte at the disarm %v", r.n, r.at.Sub(start), disarmAfter)
			}
		default:
			t.Fatal("disarming the rule did not release the held input")
		}

		time.Sleep(2 * bound) // the bound of the released stall passes
		synctest.Wait()
	})
}
