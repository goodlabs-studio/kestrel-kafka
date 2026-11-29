// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The stalls, pacing and stop-reading rules of stall_test.go, pace_test.go and stall_open_test.go at exact virtual instants, in a
// synctest bubble over in-memory transports. A connection here is a net.Pipe, which has no kernel buffer: a write that the broker
// does not read blocks until it does, so a send that a stall holds back is made from a goroutine and its completion is itself the
// evidence of when the broker read. Real-TCP twins: the tests of those three files that keep real sockets, named at each test.

// unshaped is the whole answer to an ApiVersions request on an unstalled connection of the session, taken before any rule is armed.
func (h *harness) unshaped(addr string) []byte {
	h.t.Helper()
	rc := h.dialRaw(addr)
	rd := readAll(rc.conn)
	rc.send(apiVersionsFrame())
	synctest.Wait()
	arrivals, _ := rd.snapshot()
	data := join(arrivals)
	if _, whole := frameCorrelation(data); !whole {
		h.t.Fatalf("premise: an unshaped answer is one whole frame, got %d bytes", len(data))
	}
	_ = rc.conn.Close()
	synctest.Wait()
	return data
}

// sendAsync writes frame from a goroutine and reports when the write returned.
func (r *rawClient) sendAsync(frame []byte) <-chan time.Time {
	done := make(chan time.Time, 1)
	go func() {
		_, _ = r.conn.Write(frame)
		done <- time.Now()
	}()
	return done
}

func pending(ch <-chan time.Time) bool {
	select {
	case <-ch:
		return false
	default:
		return true
	}
}

// A stopped reader answers nothing and keeps the connection open until the bound exactly; the request is not read before it
// (nothing is recorded, and the sender's write is still blocked), and at the bound the request is read, answered whole and recorded.
// Twin: TestStopReadingHoldsTheRequestUntilTheBoundAndKeepsTheConnectionOpen.
func TestStopReadingHoldsTheRequestUntilTheBoundExactlyAndKeepsTheConnectionOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		addr := started.BootstrapAddresses[0]
		want := h.unshaped(addr)
		tl := h.follow("s1")
		synctest.Wait()
		requests := count(tl.snapshot(), isRequest) // the probe's own request, recorded before any rule
		if err := h.armStall("s1", "stop", 1, u64(0), nil, uint32(stallBound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		rc := h.dialRaw(addr)
		rd := readAll(rc.conn)
		sent := time.Now()
		written := rc.sendAsync(apiVersionsFrame())
		synctest.Wait()

		time.Sleep(stallBound - time.Nanosecond)
		synctest.Wait()
		if arrivals, ended := rd.snapshot(); len(arrivals) != 0 || ended {
			t.Fatalf("a stopped reader answers nothing and does not close: %+v ended=%v", arrivals, ended)
		}
		if n := count(tl.snapshot(), isRequest); n != requests {
			t.Fatalf("nothing was read from the connection while it was stalled, yet %d new requests are recorded", n-requests)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, ended := rd.snapshot()
		if ended || len(arrivals) != 1 || !bytes.Equal(arrivals[0].data, want) {
			t.Fatalf("at the bound the request is read and answered in full, byte for byte as unshaped: %d pieces ended=%v", len(arrivals), ended)
		}
		if at := arrivals[0].at.Sub(sent); at != stallBound {
			t.Fatalf("the answer came %v after the request, want exactly the bound %v", at, stallBound)
		}
		if at := (<-written).Sub(sent); at != stallBound {
			t.Fatalf("the broker read the request %v after it was sent, want exactly the bound %v", at, stallBound)
		}
		tl.await("the request once released", isRequest)
		// the rule acted once: the next connection is served at once
		next := h.dialRaw(addr)
		nd := readAll(next.conn)
		at := time.Now()
		next.send(apiVersionsFrame())
		synctest.Wait()
		if got, _ := nd.snapshot(); len(got) != 1 || got[0].at != at || !bytes.Equal(got[0].data, want) {
			t.Fatalf("a spent stall rule stalls nothing: %+v", got)
		}
	})
}

// An output stall lets exactly the declared bytes through, holds the rest until the bound exactly without closing, then delivers
// the rest whole and in order. Twin: TestStallOutputWritesUpToTheBoundaryThenHoldsTheRest.
func TestStallOutputWritesUpToTheBoundaryThenHoldsTheRestUntilTheBoundExactly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		want := h.unshaped(started.BootstrapAddresses[0])
		tl := h.follow("s1")
		synctest.Wait()
		writes := count(tl.snapshot(), isWritten) // the probe's own response
		if err := h.armStall("s1", "out", 1, nil, u64(6), uint32(stallBound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(apiVersionsFrame())
		synctest.Wait()

		arrivals, ended := rd.snapshot()
		if ended || len(arrivals) != 1 || !bytes.Equal(arrivals[0].data, want[:6]) || arrivals[0].at != sent {
			t.Fatalf("exactly the six bytes before the boundary arrive at once, and the connection stays open: %+v ended=%v", arrivals, ended)
		}
		tl.await("the request, which is read and handled", isRequest)
		time.Sleep(stallBound - time.Nanosecond)
		synctest.Wait()
		if rd.total() != 6 {
			t.Fatalf("a byte beyond the boundary arrived one nanosecond before the bound: %d bytes", rd.total())
		}
		if n := count(tl.snapshot(), isWritten); n != writes {
			t.Fatalf("a response held back mid-frame is not recorded as written: %d new", n-writes)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, ended = rd.snapshot()
		if ended || len(arrivals) != 2 || !bytes.Equal(arrivals[1].data, want[6:]) {
			t.Fatalf("the rest arrives whole at the bound: %d pieces ended=%v", len(arrivals), ended)
		}
		if at := arrivals[1].at.Sub(sent); at != stallBound {
			t.Fatalf("the rest came %v after the request, want exactly the bound %v", at, stallBound)
		}
		tl.await("the response once written", isWritten)
		if n := count(tl.snapshot(), isWritten); n != writes+1 {
			t.Fatalf("recorded written once: %d new", n-writes)
		}
	})
}

// An input stall reads up to the boundary and holds the rest of the stream until the bound exactly; a blackhole holds both
// directions. Twin: TestStallInputReadsUpToTheBoundaryAndBlackholeStopsBothDirections.
func TestStallInputReadsUpToTheBoundaryAndBlackholeStopsBothDirectionsUntilTheBoundExactly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		addr := started.BootstrapAddresses[0]
		want := h.unshaped(addr)
		frame := len(apiVersionsFrame())
		if err := h.armStall("s1", "in", 1, u64(uint64(frame)), nil, uint32(stallBound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		rc := h.dialRaw(addr)
		rd := readAll(rc.conn)
		rc.send(apiVersionsFrame())
		synctest.Wait()
		if arrivals, _ := rd.snapshot(); len(arrivals) != 1 || !bytes.Equal(arrivals[0].data, want) {
			t.Fatalf("the first request is entirely before the boundary and is answered at once: %+v", arrivals)
		}
		sent := time.Now()
		written := rc.sendAsync(apiVersionsFrame())
		synctest.Wait()
		time.Sleep(stallBound - time.Nanosecond)
		synctest.Wait()
		if arrivals, ended := rd.snapshot(); len(arrivals) != 1 || ended {
			t.Fatalf("the second request is beyond the boundary and is not read: %d pieces ended=%v", len(arrivals), ended)
		}
		if !pending(written) {
			t.Fatal("the broker read a byte beyond the boundary before the bound")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, _ := rd.snapshot()
		if len(arrivals) != 2 || !bytes.Equal(arrivals[1].data, want) || arrivals[1].at.Sub(sent) != stallBound {
			t.Fatalf("it is read and answered at the bound exactly: %+v", arrivals)
		}

		// a blackhole: the first request is read and handled, no byte of its answer leaves, nothing more is read
		if err := h.armStall("s1", "hole", 1, u64(uint64(frame)), u64(0), uint32(stallBound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		hole := h.dialRaw(addr)
		hd := readAll(hole.conn)
		sent = time.Now()
		hole.send(apiVersionsFrame())
		synctest.Wait()
		time.Sleep(stallBound - time.Nanosecond)
		synctest.Wait()
		if got, ended := hd.snapshot(); len(got) != 0 || ended {
			t.Fatalf("a blackhole sends nothing and does not close: %+v ended=%v", got, ended)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		got, _ := hd.snapshot()
		if len(got) != 1 || !bytes.Equal(got[0].data, want) || got[0].at.Sub(sent) != stallBound {
			t.Fatalf("the answer arrives only at the bound exactly: %+v", got)
		}
	})
}

// Closing the session releases a stall at once, not at its bound, and records the close once. Twin:
// TestTheCloseOfTheSessionReleasesAStallAndRecordsTheCloseOnce.
func TestTheCloseOfTheSessionReleasesAStallBeforeItsBoundAndRecordsTheCloseOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = time.Minute
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		addr := started.BootstrapAddresses[0]
		start := time.Now()
		var rd *reader
		events := h.closeAndCollect("s1", func() {
			if err := h.armStall("s1", "long", 1, u64(0), nil, uint32(bound/time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			rc := h.dialRaw(addr)
			rd = readAll(rc.conn)
			rc.sendAsync(apiVersionsFrame())
			time.Sleep(300 * time.Millisecond)
			synctest.Wait()
			if got, ended := rd.snapshot(); len(got) != 0 || ended {
				t.Fatalf("stalled: %+v ended=%v", got, ended)
			}
		})
		if elapsed := time.Since(start); elapsed != 300*time.Millisecond {
			t.Fatalf("the close released the stall at once, not at its bound: %v elapsed", elapsed)
		}
		synctest.Wait()
		if got, ended := rd.snapshot(); len(got) != 0 || !ended {
			t.Fatalf("the stalled connection is closed without an answer: %+v ended=%v", got, ended)
		}
		if n := count(events, isRequest); n != 0 {
			t.Fatalf("a request that was never read is never recorded: %d", n)
		}
		closed := 0
		for _, ev := range events {
			if c := ev.GetConnectionClosed(); c != nil && c.Reason == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_SHUTDOWN {
				closed++
			}
		}
		if closed != 1 {
			t.Fatalf("the stalled connection is closed by the session close, once: %v", summary(events))
		}
	})
}
