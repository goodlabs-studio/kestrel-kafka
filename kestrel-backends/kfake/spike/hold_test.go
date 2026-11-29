// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Hold feasibility (#125, #121): can the backend hold a request with kfake's documented SleepControl, and
// resolve it, without blocking unrelated traffic and without ever processing a request whose connection
// was lost? Each test fails if its assumption is false; the verdicts are in the addendum of
// docs/spikes/kfake-feasibility.md.
//
// Vocabulary: a *hold* delays the processing of one request in a control; it is *released* (kfake then
// processes it normally) or *discarded* (the control answers with an error, so kfake never applies it).
// The first resolution wins and a later one learns which. The *wrapper* is the listener wrapper of
// holdnet_test.go.

// settle bounds every wait for something that must happen. It is only ever spent on a failure: the waits
// return as soon as the condition holds, so the bound is generous (a loaded CI machine or the race detector
// may stall a goroutine for seconds) and no test depends on how long anything takes.
const settle = 30 * time.Second

const detectionLimit = settle

// awaitWrites waits until the wrapper has recorded the expected number of responses written to the
// connection for the correlation id. The wrapper records a write after the bytes were handed to the
// socket, so a client that has already read the response may run before the record exists: the count is
// a condition to wait for, not a fact at the moment the client read.
func awaitWrites(t *testing.T, n *holdNet, conn int, corr int32, want int, what string) {
	t.Helper()
	if !waitFor(settle, func() bool { return n.writesTo(conn, corr) == want }) {
		t.Fatalf("%s: got %d, want %d", what, n.writesTo(conn, corr), want)
	}
}

// awaitPending waits until kfake has read the connection's request frames off the socket (the wrapper
// collects them as they are read).
func awaitPending(t *testing.T, cn *hconn, want int) {
	t.Helper()
	if !waitFor(settle, func() bool { return cn.pending() == want }) {
		t.Fatalf("kfake read %d request frames from the connection, want %d", cn.pending(), want)
	}
}

// heldRaw sends one Produce on a raw connection to the first broker of a one-broker cluster and waits for
// it to be held. It returns the client, the hold and the wrapper's connection.
func heldRaw(t *testing.T, c *kfake.Cluster, n *holdNet, value string, holds <-chan *hold) (*rawClient, *hold) {
	t.Helper()
	rc := dialRaw(t, firstBroker(c))
	rc.send(produceFrameOf(1, 0, value))
	select {
	case h := <-holds:
		if h.conn == nil {
			t.Fatal("the control could not find the connection that carries the held request")
		}
		return rc, h
	case <-time.After(settle):
		t.Fatal("the request was never held")
		return nil, nil
	}
}

func holdProduce(t *testing.T, c *kfake.Cluster, n *holdNet) (processed *atomic.Int64, holds chan *hold) {
	t.Helper()
	holds = make(chan *hold, 1)
	processed = installHold(c, n, int16(kmsg.Produce), producesPartition(c, 0), func(h *hold) { holds <- h })
	return processed, holds
}

func oneBroker(t *testing.T) (*kfake.Cluster, *holdNet) {
	t.Helper()
	n := newHoldNet()
	return newHoldCluster(t, n, kfake.NumBrokers(1)), n
}

// ---------------------------------------------------------------------------------------------------
// 1. A hold does not block unrelated requests

// While one request is held, requests on other connections, to the same and to other partitions, and of
// other APIs, are served. The record a second connection writes lands before the held one: a hold reorders
// across connections, which is its point and the reason a scenario must say what it holds.
func TestHoldLeavesRequestsOnOtherConnectionsServed(t *testing.T) {
	n := newHoldNet()
	c := newHoldCluster(t, n)
	processed, holds := holdProduce(t, c, n)

	a := newClient(t, c, kgo.DisableIdempotentWrite(), kgo.RecordRetries(0))
	b := newClient(t, c, kgo.DisableIdempotentWrite(), kgo.RecordRetries(0))

	aDone := make(chan error, 1)
	go func() { aDone <- produce(t, a, 0, "held") }()
	h := <-holds
	if h.conn == nil {
		t.Fatal("no connection found for the held request")
	}

	start := time.Now()
	mustProduce(t, b, 1, "other-partition")
	mustProduce(t, b, 0, "same-partition-other-connection")
	if _, err := b.Request(ctx(t, settle), kmsg.NewPtrMetadataRequest()); err != nil {
		t.Fatalf("metadata while a request is held: %v", err)
	}
	t.Logf("three requests on another connection took %v while one was held", time.Since(start).Round(time.Millisecond))
	// No elapsed-time bound: the requests completing while the hold is pending (each bounded by settle) is
	// the proof that a hold does not block them; a wall-clock limit would only measure the machine.
	select {
	case err := <-aDone:
		t.Fatalf("the held produce returned (err=%v)", err)
	default:
	}

	if st, won := h.release(); !won || st != "released" {
		t.Fatalf("release: %v %v", st, won)
	}
	if err := <-aDone; err != nil {
		t.Fatalf("produce after release: %v", err)
	}
	expect(t, "p0 order (the held record is applied after the later one)", stored(t, c, 0),
		[]string{"same-partition-other-connection", "held"})
	expect(t, "p1", stored(t, c, 1), []string{"other-partition"})
	if got := processed.Load(); got < 3 {
		t.Fatalf("kfake processed %d produce requests past the hold, want at least 3", got)
	}
}

// On the connection that carries the held request, nothing else is handled until it is resolved: kfake
// reads the next request off the connection but does not hand it to its loop while the first is held
// (documented per-connection ordering). A hold that waits for a later request on its own connection
// deadlocks. Two Produce requests are pipelined on one raw connection.
func TestHoldBlocksTheSameConnectionAndKeepsOrder(t *testing.T) {
	c, n := oneBroker(t)
	processed, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "first", holds)

	rc.send(produceFrameOf(2, 0, "second"))
	if _, err := rc.readResponse(800 * time.Millisecond); err == nil {
		t.Fatal("a response arrived while the first request was held")
	}
	if got := processed.Load(); got != 0 {
		t.Fatalf("a request was processed on the held connection: %d", got)
	}
	expect(t, "high watermark while held", c.PartitionInfo(topic, 0).HighWatermark, 0)

	h.release()
	var order []int32
	for i := 0; i < 2; i++ {
		corr, err := rc.readResponse(settle)
		if err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
		order = append(order, corr)
	}
	expect(t, "response order", order, []int32{1, 2})
	expect(t, "log", logOf(t, c, 0), []string{"first", "second"})
}

// Closing the cluster with a held request and with traffic on other connections returns, and the client
// of the held request is released.
func TestCloseWithAHeldRequestAndOtherLiveConnectionsDoesNotHang(t *testing.T) {
	n := newHoldNet()
	c, err := kfake.NewCluster(kfake.NumBrokers(3), kfake.SeedTopics(2, topic), kfake.ListenFn(n.ListenFn()))
	if err != nil {
		t.Fatal(err)
	}
	_, holds := holdProduce(t, c, n)
	a := newClient(t, c, kgo.DisableIdempotentWrite(), kgo.RecordRetries(0))
	b := newClient(t, c, kgo.DisableIdempotentWrite(), kgo.RecordRetries(0))
	mustProduce(t, b, 1, "warm")

	aDone := make(chan error, 1)
	go func() { aDone <- produce(t, a, 0, "held") }()
	<-holds

	closed := make(chan struct{})
	start := time.Now()
	go func() { c.Close(); close(closed) }()
	select {
	case <-closed:
		t.Logf("Close returned after %v", time.Since(start).Round(time.Millisecond))
	case <-time.After(settle):
		t.Fatal("Close hung with a held request")
	}
	select {
	case err := <-aDone:
		t.Logf("the held produce ended with: %v", err)
	case <-time.After(settle):
		t.Fatal("the client of the held request was never released")
	}
}

// ---------------------------------------------------------------------------------------------------
// 2. Detecting that the connection of a held request was lost

func awaitLost(t *testing.T, h *hold, since time.Time) time.Duration {
	t.Helper()
	select {
	case <-h.conn.lost:
		d := h.conn.lostAt.Sub(since)
		t.Logf("lost after %v via %s", d.Round(time.Millisecond), h.conn.lostVia)
		return d
	case <-time.After(detectionLimit):
		t.Fatalf("the loss of the connection of a held request was not detected within %v", detectionLimit)
		return 0
	}
}

func TestLossOfAHeldRequestsConnectionIsDetected_ClientClose(t *testing.T) {
	c, n := oneBroker(t)
	_, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "doomed", holds)

	at := time.Now()
	rc.closeGracefully()
	awaitLost(t, h, at)
	if got := h.conn.lostVia; got != "read error: EOF" {
		t.Fatalf("want the loss seen as a Read EOF, got %q", got)
	}
	waitResolved(t, h, "discarded")
}

func TestLossOfAHeldRequestsConnectionIsDetected_Reset(t *testing.T) {
	c, n := oneBroker(t)
	_, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "doomed", holds)

	at := time.Now()
	rc.reset()
	awaitLost(t, h, at)
	t.Logf("reset seen as: %s", h.conn.lostVia)
	waitResolved(t, h, "discarded")
}

func waitResolved(t *testing.T, h *hold, want string) {
	t.Helper()
	if !waitFor(detectionLimit, func() bool { return h.resolution() != "pending" }) {
		t.Fatalf("the hold was never resolved")
	}
	expect(t, "resolution", h.resolution(), want)
}

// A broker that is removed ends the connections held to it only because the transport closes them:
// kfake's RemoveNode closes the listener and nothing else. Without that close the connection, and the hold
// on it, survive the removal.
func twoBrokerHold(t *testing.T) (*kfake.Cluster, *holdNet, *rawClient, *hold, int32) {
	t.Helper()
	n := newHoldNet()
	c := newHoldCluster(t, n, kfake.NumBrokers(3))
	const node = 2
	if err := c.MoveTopicPartition(topic, 0, node); err != nil {
		t.Fatal(err)
	}
	_, holds := holdProduce(t, c, n)
	rc := dialRaw(t, c.ListenAddrs()[node])
	rc.send(produceFrameOf(1, 0, "doomed"))
	select {
	case h := <-holds:
		if h.conn == nil {
			t.Fatal("no connection for the held request")
		}
		return c, n, rc, h, node
	case <-time.After(settle):
		t.Fatal("never held")
		return nil, nil, nil, nil, 0
	}
}

func TestLossOfAHeldRequestsConnectionIsDetected_BrokerRemoval(t *testing.T) {
	c, n, rc, h, node := twoBrokerHold(t)
	_, port, _ := net.SplitHostPort(c.ListenAddrs()[node])
	p, _ := net.LookupPort("tcp", port)

	at := time.Now()
	if err := c.RemoveNode(node); err != nil {
		t.Fatal(err)
	}
	if closed := n.closeOn(p); closed != 1 {
		t.Fatalf("the transport closed %d connections of the removed broker, want 1", closed)
	}
	awaitLost(t, h, at)
	waitResolved(t, h, "discarded")
	if _, err := rc.readResponse(2 * time.Second); err == nil {
		t.Fatal("the client got a response from a removed broker")
	}
}

func TestBrokerRemovalAloneDoesNotEndTheConnectionOfAHeldRequest(t *testing.T) {
	c, _, rc, h, node := twoBrokerHold(t)
	if err := c.RemoveNode(node); err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.conn.lost:
		t.Fatalf("kfake ended the connection of a removed broker itself (%s); the transport need not", h.conn.lostVia)
	case <-time.After(1500 * time.Millisecond):
	}
	// The hold is still pending and, released, is handled by kfake on a broker that no longer exists: the
	// connection answers. RemoveNode reshuffled the leaders, so the answer is a leadership error and the
	// record is not applied, but that is the cluster's doing, not the hold's.
	expect(t, "resolution", h.resolution(), "pending")
	h.release()
	if _, err := rc.readResponse(settle); err != nil {
		t.Fatalf("the removed broker's connection did not answer the released request: %v", err)
	}
	t.Logf("a released request on a removed broker's connection was answered; high watermark %d",
		c.PartitionInfo(topic, 0).HighWatermark)
}

// A peer that vanished without a FIN or RST (a half-open connection: a dead host, a dropped route) cannot
// be told from a quiet one. A proxy blackholes the traffic and closes the client's side silently; the broker
// side never sees a close, so the held request is never discarded by detection.
func TestHalfOpenConnectionOfAHeldRequestIsNotDetected(t *testing.T) {
	c, n := oneBroker(t)
	_, holds := holdProduce(t, c, n)
	p := newBlackholeProxy(t, firstBroker(c))

	rc := dialRaw(t, p.addr())
	rc.send(produceFrameOf(1, 0, "ghost"))
	var h *hold
	select {
	case h = <-holds:
	case <-time.After(settle):
		t.Fatal("never held")
	}
	if h.conn == nil {
		t.Fatal("no connection for the held request")
	}
	p.blackhole() // nothing flows any more, and the client's side is dropped without telling the broker
	rc.reset()

	select {
	case <-h.conn.lost:
		t.Fatalf("a half-open connection was reported lost (%s); the experiment is not half-open", h.conn.lostVia)
	case <-time.After(3 * time.Second):
	}
	expect(t, "resolution after 3s of silence", h.resolution(), "pending")
	t.Log("not detectable: no event for 3s; only a bound (a timed discard) or a keepalive can end this hold")

	// Only the proxy ending the broker side makes the loss visible.
	p.closeBackend()
	awaitLost(t, h, time.Now())
}

// With a second request pipelined behind the held one, kfake has read both off the connection and stops
// reading, so the wrapper sees no Read error: a client that closes is not detected while the hold lasts.
// Release then finds the connection gone.
func TestPipelinedRequestBehindAHoldBlindsDetection(t *testing.T) {
	c, n := oneBroker(t)
	_, holds := holdProduce(t, c, n)
	rc := dialRaw(t, firstBroker(c))
	rc.send(produceFrameOf(1, 0, "held"), produceFrameOf(2, 0, "behind"))
	h := <-holds
	if h.conn == nil {
		t.Fatal("no connection for the held request")
	}
	// Close the client only once kfake has read the second frame, so that the wrapper sees both.
	awaitPending(t, h.conn, 2)
	rc.closeGracefully()

	select {
	case <-h.conn.lost:
		t.Fatalf("the loss was detected (%s): kfake was still reading, which weakens the finding", h.conn.lostVia)
	case <-time.After(1500 * time.Millisecond):
	}
	expect(t, "resolution", h.resolution(), "pending")
	t.Log("blind: kfake stopped reading the connection once it held a second request")
}

// ---------------------------------------------------------------------------------------------------
// 3. Discard never processes

func TestDiscardedHoldIsNeverProcessedAndReleaseAfterDiscardIsInert(t *testing.T) {
	c, n := oneBroker(t)
	processed, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "doomed", holds)

	rc.reset()
	waitResolved(t, h, "discarded")

	if st, won := h.release(); won || st != "discarded" {
		t.Fatalf("release after discard: %q won=%v, want the discarded result and no win", st, won)
	}
	time.Sleep(400 * time.Millisecond)
	expect(t, "high watermark", c.PartitionInfo(topic, 0).HighWatermark, 0)
	expect(t, "requests processed past the hold", processed.Load(), 0)

	// The cluster is healthy and the log holds only what was produced afterwards: the witness is a record
	// that must be absent, read by an independent client.
	fresh := newClient(t, c, kgo.DisableIdempotentWrite())
	mustProduce(t, fresh, 0, "after")
	expect(t, "log", logOf(t, c, 0), []string{"after"})
}

func TestReleaseThatWinsIsProcessedOnceEvenIfTheConnectionLaterGoes(t *testing.T) {
	c, n := oneBroker(t)
	processed, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "kept", holds)

	if st, won := h.release(); !won || st != "released" {
		t.Fatalf("release: %q %v", st, won)
	}
	rc.reset()
	if st, won := h.discard("late loss"); won || st != "released" {
		t.Fatalf("a loss after release must not undo it: %q won=%v", st, won)
	}
	if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 }) {
		t.Fatal("the released request was not applied")
	}
	expect(t, "log", logOf(t, c, 0), []string{"kept"})
	expect(t, "processed once", processed.Load(), 1)
}

// Release and connection loss race. Whichever wins, the log agrees with the resolution: a record is in the
// log exactly when the release won, never twice and never after a discard.
func TestReleaseVersusConnectionLossRaceLeavesTheLogConsistent(t *testing.T) {
	const rounds = 60
	var released, discarded int
	for i := 0; i < rounds; i++ {
		c, n := oneBroker(t)
		_, holds := holdProduce(t, c, n)
		rc, h := heldRaw(t, c, n, "x", holds)

		var wg sync.WaitGroup
		wg.Add(2)
		start := make(chan struct{})
		jitter := time.Duration(i%8) * 150 * time.Microsecond
		go func() { defer wg.Done(); <-start; time.Sleep(jitter); h.release() }()
		go func() { defer wg.Done(); <-start; rc.reset() }()
		close(start)
		wg.Wait()

		state := h.resolution()
		switch state {
		case "released":
			released++
			if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark >= 1 }) {
				t.Fatalf("round %d: released but not applied", i)
			}
			time.Sleep(50 * time.Millisecond)
			expect(t, "released: high watermark", c.PartitionInfo(topic, 0).HighWatermark, 1)
		case "discarded":
			discarded++
			time.Sleep(100 * time.Millisecond)
			expect(t, "discarded: high watermark", c.PartitionInfo(topic, 0).HighWatermark, 0)
		default:
			t.Fatalf("round %d: unresolved: %s", i, state)
		}
	}
	t.Logf("%d rounds: %d released, %d discarded, no inconsistency", rounds, released, discarded)
}

// ---------------------------------------------------------------------------------------------------
// 4. Release processes once, and the transport attributes the response to its request

// Two connections each send a request with the same correlation id. The held one is released: kfake
// processes it once, the response is written once, to the held request's connection and to no other, and
// the frame stays pending until that write (the frame of ADR-0015 3a is the claim on the request).
func TestReleasedHoldIsProcessedOnceAndItsResponseIsAttributed(t *testing.T) {
	c, n := oneBroker(t)
	processed, holds := holdProduce(t, c, n)

	var gateOpen = make(chan struct{})
	var gated atomic.Bool
	n.gate = func(cn *hconn, corr int32) <-chan struct{} {
		if gated.Load() {
			return gateOpen
		}
		return nil
	}

	a, h := heldRaw(t, c, n, "held", holds)
	corr := int32(1)

	// Another connection with the same correlation id is served and answered: attribution is by
	// connection and correlation id together, never by correlation id alone.
	b := dialRaw(t, firstBroker(c))
	b.send(produceFrameOf(corr, 1, "other"))
	if got, err := b.readResponse(settle); err != nil || got != corr {
		t.Fatalf("other connection: corr=%d err=%v", got, err)
	}
	bConn := connFrom(t, n, b)
	awaitWrites(t, n, bConn.id, corr, 1, "responses to the other connection")
	expect(t, "held connection: responses written", n.writesTo(h.conn.id, corr), 0)
	if !h.conn.pendingCorr(corr) {
		t.Fatal("the frame of the held request is not pending")
	}

	// Freeze the response after processing, to look at the state between processing and the write.
	gated.Store(true)
	h.release()
	if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 }) {
		t.Fatal("the released request was not processed")
	}
	if !h.conn.pendingCorr(corr) {
		t.Fatal("the frame was dropped before its response was written")
	}
	expect(t, "responses written while the write is held", n.writesTo(h.conn.id, corr), 0)
	if _, err := a.readResponse(300 * time.Millisecond); err == nil {
		t.Fatal("the client received a response that the transport had not written")
	}

	close(gateOpen)
	if got, err := a.readResponse(settle); err != nil || got != corr {
		t.Fatalf("held connection response: corr=%d err=%v", got, err)
	}
	if !waitFor(settle, func() bool { return !h.conn.pendingCorr(corr) }) {
		t.Fatal("the frame is still pending after its response was written")
	}
	awaitWrites(t, n, h.conn.id, corr, 1, "responses written to the held connection")
	awaitWrites(t, n, bConn.id, corr, 1, "responses written to the other connection")
	expect(t, "log p0 (processed once)", logOf(t, c, 0), []string{"held"})
	// processed counts the other connection's request and the released one.
	expect(t, "requests past the hold", processed.Load(), 2)
}

// ---------------------------------------------------------------------------------------------------
// 5. Holding a response write (route 5b)

// A response whose write is held after its request was processed stalls its own connection only: kfake's
// request loop and every other connection go on.
func TestHeldResponseWriteStallsOnlyItsOwnConnection(t *testing.T) {
	n := newHoldNet()
	c := newHoldCluster(t, n, kfake.NumBrokers(1))
	release := make(chan struct{})
	var heldConn atomic.Int64
	n.gate = func(cn *hconn, corr int32) <-chan struct{} {
		// Hold the response of the first Produce response only (the frame of the connection that
		// produced "a").
		if cn.pendingProduce() && heldConn.CompareAndSwap(0, int64(cn.id)) {
			return release
		}
		return nil
	}

	a := dialRaw(t, firstBroker(c))
	a.send(produceFrameOf(1, 0, "a"))
	if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 }) {
		t.Fatal("the request was not applied")
	}
	if _, err := a.readResponse(300 * time.Millisecond); err == nil {
		t.Fatal("the held response reached the client")
	}

	// Other connections, and the request loop itself (admin calls run through it), are not stalled.
	start := time.Now()
	b := dialRaw(t, firstBroker(c))
	for i := int32(1); i <= 3; i++ {
		b.send(produceFrameOf(i, 1, "b"))
		if got, err := b.readResponse(settle); err != nil || got != i {
			t.Fatalf("other connection: corr=%d err=%v", got, err)
		}
	}
	c.ShufflePartitionLeaders() // an admin call: it runs on the request loop
	expect(t, "p1 log", logOf(t, c, 1), []string{"b", "b", "b"})
	t.Logf("other traffic and an admin call took %v while a write was held", time.Since(start).Round(time.Millisecond))

	// The stalled connection's own later request is not served: one response is outstanding.
	a.send(produceFrameOf(2, 0, "a2"))
	time.Sleep(300 * time.Millisecond)
	expect(t, "a2 is not applied while the earlier write is held", c.PartitionInfo(topic, 0).HighWatermark, 1)

	close(release)
	for _, want := range []int32{1, 2} {
		if got, err := a.readResponse(settle); err != nil || got != want {
			t.Fatalf("after release: corr=%d err=%v, want %d", got, err, want)
		}
	}
	expect(t, "p0 log", logOf(t, c, 0), []string{"a", "a2"})
}

func (c *hconn) pendingProduce() bool {
	f := c.oldest()
	return f != nil && f.api == int16(kmsg.Produce)
}

// Closing the cluster with a held write returns when the wrapper's held write gives up on Close, which
// kfake calls on every connection of a cluster that dies. A wrapper whose held write ignores Close keeps
// only its own goroutine: Cluster.Close still returns (kfake never waits for its writers).
func TestCloseWithAHeldWriteReturns(t *testing.T) {
	for _, cooperative := range []bool{true, false} {
		name := map[bool]string{true: "cooperative", false: "uncooperative"}[cooperative]
		t.Run(name, func(t *testing.T) {
			n := newHoldNet()
			n.cooperative = cooperative
			c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topic), kfake.ListenFn(n.ListenFn()))
			if err != nil {
				t.Fatal(err)
			}
			release := make(chan struct{})
			t.Cleanup(func() { close(release) }) // lets an uncooperative write goroutine end
			n.gate = func(cn *hconn, corr int32) <-chan struct{} {
				if cn.pendingProduce() {
					return release
				}
				return nil
			}
			a := dialRaw(t, firstBroker(c))
			a.send(produceFrameOf(1, 0, "a"))
			waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 })

			closed := make(chan struct{})
			start := time.Now()
			go func() { c.Close(); close(closed) }()
			select {
			case <-closed:
				t.Logf("%s: Close returned after %v", name, time.Since(start).Round(time.Millisecond))
			case <-time.After(settle):
				t.Fatalf("%s: Close hung with a held write", name)
			}
		})
	}
}

// ---------------------------------------------------------------------------------------------------
// 6. A request kfake read from a connection that closes at that instant (ADR-0013, #94)

// Without a hold, kfake applies a request it has fully read even though the client is already gone: the
// FIN follows the data, kfake reads the data, hands it to its loop and only then sees the end of the
// stream. Nothing but a control can stop it.
func TestRequestReadBeforeTheConnectionClosesIsStillApplied(t *testing.T) {
	const rounds = 25
	for i := 0; i < rounds; i++ {
		c, _ := oneBroker(t)
		rc := dialRaw(t, firstBroker(c))
		rc.send(produceFrameOf(1, 0, "orphan"))
		rc.closeGracefully()
		if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 }) {
			t.Fatalf("round %d: kfake did not apply a request whose connection closed right after it", i)
		}
	}
	t.Logf("%d of %d orphaned requests were applied", rounds, rounds)
}

// With a hold armed, the same race never applies the request: the connection is already lost when the
// control looks, or is lost while it waits; either way the hold is discarded.
func TestRequestReadBeforeTheConnectionClosesIsDiscardedByTheHold(t *testing.T) {
	const rounds = 40
	var already, whileHeld, unread int
	for i := 0; i < rounds; i++ {
		c, n := oneBroker(t)
		var wasLost atomic.Bool
		holds := make(chan *hold, 1)
		installHold(c, n, int16(kmsg.Produce), producesPartition(c, 0), func(h *hold) {
			if h.conn != nil {
				select {
				case <-h.conn.lost:
					wasLost.Store(true)
				default:
				}
			}
			holds <- h
		})
		rc := dialRaw(t, firstBroker(c))
		if i%2 == 0 {
			rc.send(produceFrameOf(1, 0, "orphan"))
			rc.closeGracefully()
		} else {
			rc.send(produceFrameOf(1, 0, "orphan"))
			rc.reset()
		}
		// Whether kfake read the request before the connection ended is decided by the connection, not by
		// the clock: once the wrapper has seen the connection end, every byte kfake read was collected, so
		// a frame still pending is a request that will reach the control, and none means it was never read.
		// A reset can arrive before the listener accepts the connection at all, and then the wrapper never
		// sees it and nothing was read. That is the one case with no event to wait for, so it is bounded
		// (and only counted as unread; the invariant checked is that nothing is applied).
		var cn *hconn
		if i%2 == 0 {
			cn = connFrom(t, n, rc)
		} else if !waitFor(2*time.Second, func() bool { cn = n.connByRemotePort(rc.localPort()); return cn != nil }) {
			unread++
			expect(t, "never accepted, not applied", c.PartitionInfo(topic, 0).HighWatermark, 0)
			continue
		}
		select {
		case <-cn.lost:
		case <-time.After(settle):
			t.Fatalf("round %d: the wrapper never saw the connection end", i)
		}
		var h *hold
		if cn.pending() == 0 {
			if i%2 == 0 {
				t.Fatalf("round %d: a graceful close lost the request that preceded it", i)
			}
			// The request was reset away before kfake read it (RST discards unread data): nothing to hold.
			unread++
			expect(t, "unread request is not applied", c.PartitionInfo(topic, 0).HighWatermark, 0)
			continue
		}
		select {
		case h = <-holds:
		case <-time.After(settle):
			t.Fatalf("round %d: a request kfake read was never handed to the control", i)
		}
		if h.conn == nil {
			t.Fatalf("round %d: no connection found for the request", i)
		}
		waitResolved(t, h, "discarded")
		if wasLost.Load() {
			already++
		} else {
			whileHeld++
		}
		time.Sleep(60 * time.Millisecond)
		expect(t, "high watermark", c.PartitionInfo(topic, 0).HighWatermark, 0)
	}
	t.Logf("connection already lost when the control ran: %d; lost while held: %d; reset before kfake read it: %d; none applied", already, whileHeld, unread)
}

// ---------------------------------------------------------------------------------------------------
// the proxy of the half-open experiment

type blackholeProxy struct {
	t       *testing.T
	l       net.Listener
	target  string
	mu      sync.Mutex
	hole    bool
	backend net.Conn
}

func newBlackholeProxy(t *testing.T, target string) *blackholeProxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &blackholeProxy{t: t, l: l, target: target}
	t.Cleanup(func() { _ = l.Close(); p.closeBackend() })
	go func() {
		front, err := l.Accept()
		if err != nil {
			return
		}
		back, err := net.Dial("tcp", target)
		if err != nil {
			return
		}
		p.mu.Lock()
		p.backend = back
		p.mu.Unlock()
		go p.copy(back, front)
		go p.copy(front, back)
	}()
	return p
}

func (p *blackholeProxy) addr() string { return p.l.Addr().String() }

func (p *blackholeProxy) blackhole() {
	p.mu.Lock()
	p.hole = true
	p.mu.Unlock()
}

func (p *blackholeProxy) copy(dst, src net.Conn) {
	buf := make([]byte, 4096)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			hole := p.hole
			p.mu.Unlock()
			if !hole {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
		}
		if err != nil {
			// A closed front (the dropped client) is swallowed: the backend is never told.
			if !errors.Is(err, net.ErrClosed) && err.Error() != "" {
				p.mu.Lock()
				hole := p.hole
				p.mu.Unlock()
				if hole {
					return
				}
				_ = dst.Close()
			}
			return
		}
	}
}

func (p *blackholeProxy) closeBackend() {
	p.mu.Lock()
	b := p.backend
	p.mu.Unlock()
	if b != nil {
		_ = b.Close()
	}
}

// ---------------------------------------------------------------------------------------------------
// Production configuration: kfake.SleepOutOfOrder (adapter/cluster/cluster.go)

// The production cluster is created with SleepOutOfOrder, which changes two things the default mode
// shows: later requests on a held connection are handled, and kfake keeps reading the connection while a
// request is held. The tests above that do not depend on the mode run again with it.
func TestHoldInProductionMode(t *testing.T) {
	oooMode = true
	t.Cleanup(func() { oooMode = false })
	for name, f := range map[string]func(*testing.T){
		"ClientClose":        TestLossOfAHeldRequestsConnectionIsDetected_ClientClose,
		"Reset":              TestLossOfAHeldRequestsConnectionIsDetected_Reset,
		"BrokerRemoval":      TestLossOfAHeldRequestsConnectionIsDetected_BrokerRemoval,
		"BrokerRemovalAlone": TestBrokerRemovalAloneDoesNotEndTheConnectionOfAHeldRequest,
		"HalfOpen":           TestHalfOpenConnectionOfAHeldRequestIsNotDetected,
		"DiscardInert":       TestDiscardedHoldIsNeverProcessedAndReleaseAfterDiscardIsInert,
		"ReleaseWins":        TestReleaseThatWinsIsProcessedOnceEvenIfTheConnectionLaterGoes,
		"Race":               TestReleaseVersusConnectionLossRaceLeavesTheLogConsistent,
		"Attributed":         TestReleasedHoldIsProcessedOnceAndItsResponseIsAttributed,
		"HeldWrite":          TestHeldResponseWriteStallsOnlyItsOwnConnection,
		"OrphanApplied":      TestRequestReadBeforeTheConnectionClosesIsStillApplied,
		"OrphanDiscarded":    TestRequestReadBeforeTheConnectionClosesIsDiscardedByTheHold,
		"OtherConnections":   TestHoldLeavesRequestsOnOtherConnectionsServed,
	} {
		t.Run(name, f)
	}
}

// With SleepOutOfOrder a request pipelined behind a held one on the same connection IS handled (applied)
// while the first is held, and its response waits for the first: order is kept on the wire, not in the log.
func TestOutOfOrderSameConnectionHandlesLaterRequestsWhileHeld(t *testing.T) {
	oooMode = true
	t.Cleanup(func() { oooMode = false })
	c, n := oneBroker(t)
	processed, holds := holdProduce(t, c, n)
	rc, h := heldRaw(t, c, n, "first", holds)

	rc.send(produceFrameOf(2, 0, "second"))
	if !waitFor(settle, func() bool { return c.PartitionInfo(topic, 0).HighWatermark == 1 }) {
		t.Fatal("with SleepOutOfOrder the second request should be applied while the first is held")
	}
	expect(t, "second processed past the hold", processed.Load(), 1)
	if _, err := rc.readResponse(500 * time.Millisecond); err == nil {
		t.Fatal("the second response overtook the held first one on the wire")
	}
	h.release()
	var order []int32
	for i := 0; i < 2; i++ {
		corr, err := rc.readResponse(settle)
		if err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
		order = append(order, corr)
	}
	expect(t, "response order", order, []int32{1, 2})
	expect(t, "log (the held record lands after the later one)", logOf(t, c, 0), []string{"second", "first"})
}

// With SleepOutOfOrder kfake keeps reading while a request is held, so a close is seen even with a second
// request pipelined behind the held one (the case that blinds the default mode).
func TestOutOfOrderPipelinedRequestDoesNotBlindDetection(t *testing.T) {
	oooMode = true
	t.Cleanup(func() { oooMode = false })
	c, n := oneBroker(t)
	_, holds := holdProduce(t, c, n)
	rc := dialRaw(t, firstBroker(c))
	rc.send(produceFrameOf(1, 0, "held"), produceFrameOf(2, 0, "behind"))
	h := <-holds
	if h.conn == nil {
		t.Fatal("no connection for the held request")
	}
	awaitPending(t, h.conn, 2)
	rc.closeGracefully()
	awaitLost(t, h, time.Now())
	waitResolved(t, h, "discarded")
}
