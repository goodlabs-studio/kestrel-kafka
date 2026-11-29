// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// What the transport owes a hold (ADR-0015 section 3a, B2 guarantees): the connection of a bound request and a
// signal that closes when it is lost, no hold for a request without a binding, a frame that is retired when a
// hold is discarded and kept when it is released, and the claim of a request that arrives while an earlier one
// of its connection is still held.

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// awaitClosed asserts that ch is closed once everything that can run has run. It must be called inside a synctest bubble: the
// signal is closed by the transport's own goroutines, so "closed by now" needs no clock, and a signal that never closes fails
// here at once instead of after a timeout.
func awaitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	synctest.Wait()
	if !isClosed(ch) {
		t.Fatalf("%s: never closed", what)
	}
}

// stageOn stages req the way kfake names a request: by the connection it was read from and its position there. The request is the
// oldest frame of c that nothing has claimed. A test names the connection because the transport infers nothing from bytes.
func stageOn(tr *Transport, c *tconn, req kmsg.Request) {
	c.mu.Lock()
	var info kfake.RequestInfo
	found := false
	for _, f := range c.queue {
		if !f.claimed {
			info, found = kfake.RequestInfo{Conn: c, Seq: f.seq, CorrelationID: f.corr}, true
			break
		}
	}
	c.mu.Unlock()
	if !found {
		tr.mu.Lock()
		for _, f := range tr.orphans {
			if f.conn == c && !f.orphanTaken {
				info, found = kfake.RequestInfo{Conn: c, Seq: f.seq, CorrelationID: f.corr}, true
				break
			}
		}
		tr.mu.Unlock()
	}
	tr.identify = func() (kfake.RequestInfo, bool) { return info, found }
	tr.stage(req)
	tr.identify = nil
}

// stageAny stages req on the one connection that has a frame nothing has claimed, or on the oldest closed connection's frame when
// there are some. A test with two live connections holding frames must name one with stageOn: nothing here guesses.
func stageAny(tr *Transport, req kmsg.Request) {
	tr.mu.Lock()
	var live []*tconn
	for c := range tr.conns {
		c.mu.Lock()
		for _, f := range c.queue {
			if !f.claimed {
				live = append(live, c)
				break
			}
		}
		c.mu.Unlock()
	}
	var orphan *tconn
	for _, f := range tr.orphans {
		if !f.orphanTaken {
			orphan = f.conn
			break
		}
	}
	tr.mu.Unlock()
	switch {
	case orphan != nil && len(live) == 0:
		stageOn(tr, orphan, req)
	case orphan == nil && len(live) == 1:
		stageOn(tr, live[0], req)
	case orphan == nil && len(live) == 0:
		tr.identify = func() (kfake.RequestInfo, bool) { return kfake.RequestInfo{}, false }
		tr.stage(req)
		tr.identify = nil
	default:
		panic("stageAny: more than one connection holds an unclaimed frame; name one with stageOn")
	}
}

func stageAndBind(tr *Transport, req kmsg.Request, id string) {
	stageAny(tr, req)
	tr.bind(id)
}

func stageOnAndBind(tr *Transport, c *tconn, req kmsg.Request, id string) {
	stageOn(tr, c, req)
	tr.bind(id)
}

// Given a request bound to exactly one connection, then a hold finds that connection's id, and its loss signal
// closes when the connection closes, whoever closes it.
func TestAHoldTargetIsTheConnectionOfABoundRequestAndItsLossSignalClosesWithIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&defects{})
		a, b := observedConn(t, tr), observedConn(t, tr)
		a.lost, b.lost = make(chan struct{}), make(chan struct{})
		a.collect(produceFrame(1, "from-a"))
		b.collect(produceFrame(1, "from-b"))
		stageOnAndBind(tr, b, produceRequest("from-b"), "req-1")

		target, err := tr.HoldTarget("req-1")
		if err != nil {
			t.Fatal(err)
		}
		if target.Connection != b.id {
			t.Fatalf("the hold watches the connection that sent the bytes: %s, want %s", target.Connection, b.id)
		}
		if isClosed(target.Lost) {
			t.Fatal("a live connection is not lost")
		}
		_ = a.Close()
		if isClosed(target.Lost) {
			t.Fatal("the loss of another connection is not this one's")
		}
		_ = b.Close()
		awaitClosed(t, target.Lost, "the loss of the connection")
	})
}

// A read that fails is a lost connection, and is seen without the connection being closed by anyone: kfake may
// not be reading it at all.
func TestAFailedReadIsALostConnectionButATimeoutIsNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&defects{})
		c := observedConn(t, tr)
		c.lost = make(chan struct{})
		c.Conn.Close() // the peer is gone: the next read fails
		if _, err := c.Read(make([]byte, 1)); err == nil {
			t.Fatal("a read on a closed pipe must fail")
		}
		awaitClosed(t, c.lost, "a failed read")

		slow := observedConn(t, tr)
		slow.lost = make(chan struct{})
		const wait = 10 * time.Millisecond
		start := time.Now()
		_ = slow.Conn.SetReadDeadline(start.Add(wait))
		if _, err := slow.Read(make([]byte, 1)); err == nil {
			t.Fatal("a read past its deadline must fail")
		}
		if elapsed := time.Since(start); elapsed != wait {
			t.Fatalf("the read ended after %v, want exactly its deadline of %v", elapsed, wait)
		}
		synctest.Wait()
		if isClosed(slow.lost) {
			t.Fatal("a timeout says nothing about the peer: only a definitive close discards a hold")
		}
	})
}

// A request kfake gave no identity the transport can find a frame by (no connection holds it) has no binding, so nothing is held:
// the hold target is refused instead of watching a guess.
func TestAHoldIsRefusedForARequestWithoutABinding(t *testing.T) {
	tr := newTransport()
	tr.Observe(&defects{})
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(8)
	// kfake gave the request no identity the transport can find a frame by (no connection holds it): it is bound to nothing.
	stageAndBind(tr, req, "req-1")

	if _, err := tr.HoldTarget("req-1"); !errors.Is(err, ErrNotBound) {
		t.Fatalf("a request no frame can be named for is never held: %v", err)
	}
	if _, err := tr.HoldTarget("req-never-seen"); !errors.Is(err, ErrNotBound) {
		t.Fatalf("a request nothing holds is never held: %v", err)
	}
	// A connection the transport does not report is not watched either: no identity, no hold.
	quiet := observedConn(t, tr)
	quiet.observed = false
	quiet.collect(produceFrame(9, "quiet"))
	stageAndBind(tr, produceRequest("quiet"), "req-2")
	if _, err := tr.HoldTarget("req-2"); !errors.Is(err, ErrNotBound) {
		t.Fatalf("a request on an unobserved connection is never held: %v", err)
	}
}

// A request kfake read before its connection closed and handled after it is still held, and is found lost at
// once: it is discarded and never processed, and the session is not failed for want of a binding.
func TestARequestHandledAfterItsConnectionClosedIsHeldAsLost(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.lost = make(chan struct{})
	c.collect(produceFrame(5, "in-flight"))
	_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
	stageAndBind(tr, produceRequest("in-flight"), "req-1")

	target, err := tr.HoldTarget("req-1")
	if err != nil {
		t.Fatalf("an orphaned request still has its connection, lost: %v", err)
	}
	if !isClosed(target.Lost) || target.Connection != c.id {
		t.Fatalf("its connection is lost already: %v %s", isClosed(target.Lost), target.Connection)
	}
	if got := d.all(); len(got) != 0 {
		t.Fatalf("not a defect: %v", got)
	}
	if _, err := tr.HoldTarget("req-1"); !errors.Is(err, ErrNotBound) {
		t.Fatalf("the kept frame is consumed by the hold that asked for it: %v", err)
	}
}

// Frame lifecycle (ADR-0015 section 3a): a discarded hold's frame is retired at once, so a later frame of the
// connection is the oldest unanswered one and is attributed to its own request; a released hold's frame stays
// until its response is written, because the response is attributed through it.
func TestADiscardedHoldsFrameIsRetiredAndAReleasedHoldsFrameStaysUntilItsResponse(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.lost = make(chan struct{})
	c.collect(produceFrame(1, "first"))
	stageAndBind(tr, produceRequest("first"), "req-1")
	target, err := tr.HoldTarget("req-1")
	if err != nil {
		t.Fatal(err)
	}

	// Released: nothing retires the frame; the response finds it.
	if len(c.queue) != 1 || !c.queue[0].claimed {
		t.Fatal("while it is held, the frame is the connection's oldest unanswered one")
	}
	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 1)); err != nil {
		t.Fatal(err)
	}
	if len(c.queue) != 0 {
		t.Fatal("the response retired the released hold's frame, attributed")
	}
	before := len(d.all()) // the eight bytes written above are not a decodable response: that defect is not under test

	// Discarded: the frame is retired without a response, and the next frame is not shadowed by it.
	c.collect(produceFrame(2, "second"))
	stageAndBind(tr, produceRequest("second"), "req-2")
	second, err := tr.HoldTarget("req-2")
	if err != nil {
		t.Fatal(err)
	}
	c.collect(produceFrame(3, "third"))
	second.Retire()
	if len(c.queue) != 1 || c.queue[0].corr != 3 {
		t.Fatalf("the discarded frame left the queue and the later frame is now the oldest: %v", c.queue)
	}
	stageAndBind(tr, produceRequest("third"), "req-3")
	if got := d.all(); len(got) != before {
		t.Fatalf("a later request is attributed, not shadowed: %v", got[before:])
	}
	if !c.queue[0].claimed || c.queue[0].requestID != "req-3" {
		t.Fatal("the later request is bound to its own frame")
	}
	tr.mu.Lock()
	_, stillKnown := tr.byRequest["req-2"]
	tr.mu.Unlock()
	if stillKnown {
		t.Fatal("a retired frame is no longer a request the transport can act on")
	}
	_ = target
}

// With SleepOutOfOrder kfake hands a request to its loop while an earlier request of the connection sleeps, so
// the frame a request belongs to is the oldest one nobody has claimed, not the oldest one.
func TestARequestBehindAHeldOneOnItsConnectionIsAttributedToItsOwnFrame(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(1, "held"))
	stageAndBind(tr, produceRequest("held"), "req-1") // sleeps in its control; its frame stays claimed and unanswered
	c.collect(produceFrame(2, "behind"))

	stageAndBind(tr, produceRequest("behind"), "req-2")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("a request behind a held one is attributable: %v", got)
	}
	if c.queue[0].requestID != "req-1" || c.queue[1].requestID != "req-2" || !c.queue[1].claimed {
		t.Fatalf("each frame is bound to its own request: %q %q", c.queue[0].requestID, c.queue[1].requestID)
	}
}

// A request that is bound and whose connection then closes before a hold looked for it is still held, as lost: the
// close does not make its connection disappear (found by repeating the orphan test under the race detector).
func TestARequestBoundBeforeItsConnectionClosedIsStillFoundByAHoldAsLost(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(5, "bound-then-closed"))
	stageAndBind(tr, produceRequest("bound-then-closed"), "req-1")

	_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})

	target, err := tr.HoldTarget("req-1")
	if err != nil {
		t.Fatalf("a request that was bound keeps its connection when it closes: %v", err)
	}
	if !isClosed(target.Lost) || target.Connection != c.id {
		t.Fatalf("its connection is lost: %v %s", isClosed(target.Lost), target.Connection)
	}
	if got := d.all(); len(got) != 0 {
		t.Fatalf("not a defect: %v", got)
	}
}
