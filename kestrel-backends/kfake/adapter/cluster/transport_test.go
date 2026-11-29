// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Attribution fails closed (#45 review): when the transport cannot establish which connection a
// request or a response belongs to, it reports a defect, which fails the session's observation. It
// never picks a connection, and never lets an observed response go unrecorded without saying so.

type defects struct {
	mu   sync.Mutex
	list []error
}

func (d *defects) ResponseWritten(string, string, *int16, *ResponseErrors, int, uint64) {}
func (d *defects) ConnectionStalled(string, string, uint64)                             {}
func (d *defects) ConnectionClosed(string, string, CloseReason, uint64)                 {}
func (d *defects) Defect(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.list = append(d.list, err)
}
func (d *defects) all() []error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]error(nil), d.list...)
}

// produceFrame is the bytes of a Produce request frame, as a client sends it.
func produceFrame(corr int32, value string) []byte {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(3)
	req.Acks = 1
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = 0
	part.Records = []byte(value)
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)

	header := make([]byte, 0, 16)
	header = binary.BigEndian.AppendUint16(header, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

// observedConn is a connection the transport tracks, over a pipe whose far end is drained.
func observedConn(t *testing.T, tr *Transport) *tconn {
	t.Helper()
	near, far := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, far) }()
	t.Cleanup(func() { _ = near.Close(); _ = far.Close() })
	tc := &tconn{Conn: near, t: tr, observed: true, id: tr.mintConnectionID(), lost: make(chan struct{})}
	tr.mu.Lock()
	tr.conns[tc] = struct{}{}
	tr.mu.Unlock()
	return tc
}

func produceRequest(value string) kmsg.Request {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(3)
	req.Acks = 1
	topic := kmsg.NewProduceRequestTopic()
	topic.Topic = "t"
	part := kmsg.NewProduceRequestTopicPartition()
	part.Records = []byte(value)
	topic.Partitions = append(topic.Partitions, part)
	req.Topics = append(req.Topics, topic)
	return req
}

func TestADistinctRequestIsStillAttributedToItsOwnConnection(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "one"))
	b.collect(produceFrame(1, "two"))

	stageOn(tr, b, produceRequest("two"))
	tr.bind("req-7")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("a request with a single holder is attributable: %v", got)
	}
	if !b.queue[0].claimed || b.queue[0].requestID != "req-7" || a.queue[0].claimed {
		t.Fatal("the request belongs to the connection that sent those bytes")
	}
}

func TestAResponseOnAnObservedConnectionThatNothingCanBeAttributedToIsADefect(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)

	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 9)); err != nil {
		t.Fatal(err)
	}

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "cannot be attributed to a request") {
		t.Fatalf("an unattributable response would silently drop its ResponseWritten, got %v", got)
	}
}

func TestAResponseOnAConnectionThatWasNeverObservedIsNotADefect(t *testing.T) {
	// The backend own probes run before observation is attached and are not part of the trace.
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.observed = false

	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 9)); err != nil {
		t.Fatal(err)
	}

	if got := d.all(); len(got) != 0 {
		t.Fatalf("unobserved traffic is outside the trace: %v", got)
	}
}

// Requests arrive as a byte stream: a frame can be split across reads and several frames can share
// one. The transport reassembles them as kfake does, one frame per request, whatever the chunking.
func TestFramesAreReassembledWhateverTheChunking(t *testing.T) {
	stream := append(produceFrame(1, "first"), produceFrame(2, "second")...)

	for name, chunk := range map[string]int{"one byte at a time": 1, "inside the size prefix": 3, "across frames": 41, "whole": len(stream)} {
		tr := newTransport()
		tc := observedConn(t, tr)
		for i := 0; i < len(stream); i += chunk {
			end := i + chunk
			if end > len(stream) {
				end = len(stream)
			}
			tc.collect(stream[i:end])
		}
		tc.mu.Lock()
		corrs := []int32{}
		for _, f := range tc.queue {
			corrs = append(corrs, f.corr)
		}
		leftover := len(tc.buf)
		tc.mu.Unlock()
		if len(corrs) != 2 || corrs[0] != 1 || corrs[1] != 2 || leftover != 0 {
			t.Errorf("%s: frames %v with %d bytes left over, want [1 2] and none", name, corrs, leftover)
		}
	}
}

// A frame that is still incomplete is held, not guessed at.
func TestAnIncompleteFrameIsHeldUntilItsLastByteArrives(t *testing.T) {
	tr := newTransport()
	tc := observedConn(t, tr)
	frame := produceFrame(9, "x")

	tc.collect(frame[:len(frame)-1])
	tc.mu.Lock()
	held := len(tc.queue)
	tc.mu.Unlock()
	if held != 0 {
		t.Fatalf("an incomplete frame was parsed: %d frames", held)
	}

	tc.collect(frame[len(frame)-1:])
	tc.mu.Lock()
	complete := len(tc.queue)
	tc.mu.Unlock()
	if complete != 1 {
		t.Fatalf("the completed frame was not parsed: %d frames", complete)
	}
}

// --- recording of what the transport reports, and attribution by kfake's request identity (formerly the tolerated ambiguity of #71) ---

// recordingObserver keeps what the transport reports, so a test can say what was recorded and what was not.
type recordingObserver struct {
	defects
	mu        sync.Mutex
	responses []string
}

func (r *recordingObserver) ResponseWritten(requestID, _ string, _ *int16, _ *ResponseErrors, _ int, _ uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.responses = append(r.responses, requestID)
}

func (r *recordingObserver) written() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.responses...)
}

// apiVersionsFrame is the bytes of an ApiVersions v3 request frame (flexible header), as a client sends it.
func apiVersionsFrame(corr int32) []byte {
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(3)
	req.ClientSoftwareName = "kestrel-test"
	req.ClientSoftwareVersion = "1"
	header := make([]byte, 0, 16)
	header = binary.BigEndian.AppendUint16(header, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	header = append(header, 0)                             // tagged fields
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

// apiVersionsResponse is a complete, decodable ApiVersions v3 response frame for correlation id corr.
func apiVersionsResponse(corr int32) []byte {
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.SetVersion(3)
	body := binary.BigEndian.AppendUint32(nil, uint32(corr))
	body = resp.AppendTo(body)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...)
}

func apiVersionsRequest() kmsg.Request {
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(3)
	req.ClientSoftwareName = "kestrel-test"
	req.ClientSoftwareVersion = "1"
	return req
}

func TestAnApiVersionsRequestIsFullyAttributedToItsOwnConnection(t *testing.T) {
	tr := newTransport()
	obs := &recordingObserver{}
	tr.Observe(obs)
	a, _ := observedConn(t, tr), observedConn(t, tr)
	a.collect(apiVersionsFrame(1))

	stageAny(tr, apiVersionsRequest())
	tr.bind("req-1")
	resp := apiVersionsResponse(1)
	if _, err := a.Write(resp); err != nil {
		t.Fatal(err)
	}

	if got := obs.written(); len(got) != 1 || got[0] != "req-1" {
		t.Fatalf("the response is recorded for its own request: %v", got)
	}
	if len(obs.all()) != 0 {
		t.Fatalf("unexpected defects: %v", obs.all())
	}
}

// blockedObserver holds a response's recording until it is released, so the window between the socket
// write and the recording is as wide as a test needs and is ended by the test, not by a clock.
type blockedObserver struct {
	recordingObserver
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newBlockedObserver() *blockedObserver {
	return &blockedObserver{entered: make(chan struct{}), release: make(chan struct{})}
}

func (b *blockedObserver) ResponseWritten(requestID, conn string, e *int16, errs *ResponseErrors, n int, cause uint64) {
	b.once.Do(func() { close(b.entered) }) // the socket write has returned: the client could read it now
	<-b.release
	b.recordingObserver.ResponseWritten(requestID, conn, e, errs, n, cause)
}

// unblock ends the recording and is safe to call twice, so a test can release early and still clean up.
func (b *blockedObserver) unblock() {
	select {
	case <-b.release:
	default:
		close(b.release)
	}
}

// writeBlocked starts a response write whose recording blocks, and returns once the socket write is done. It is called inside
// a synctest bubble, where the wait for the write is a wait on the recording being entered, not on a clock.
func writeBlocked(t *testing.T, limit time.Duration) (*Transport, *blockedObserver) {
	t.Helper()
	old := writeDrainLimit
	writeDrainLimit = limit
	t.Cleanup(func() { writeDrainLimit = old })

	tr := newTransport()
	obs := newBlockedObserver()
	t.Cleanup(obs.unblock) // never leave a goroutine blocked
	tr.Observe(obs)
	c := observedConn(t, tr)
	c.collect(apiVersionsFrame(1))
	stageAny(tr, apiVersionsRequest())
	tr.bind("req-1")
	go func() { _, _ = c.Write(apiVersionsResponse(1)) }()
	<-obs.entered
	return tr, obs
}

func shutdownReturns(tr *Transport) <-chan struct{} {
	done := make(chan struct{})
	go func() { tr.Shutdown(); close(done) }()
	return done
}

// A response the client has been given must be in the trace once the transport is shut down: the trace of
// a closed session is the one that says "never answered", and that must not be said of a request whose
// response was on the wire (#81).
//
// It runs in a synctest bubble over the real transport and an in-memory pipe: "shutdown has not returned" is asserted after
// every goroutine that can run has run, one nanosecond before the drain bound, not after a real 100ms of hoping.
func TestShutdownWaitsForAResponseAlreadyOnTheWireToBeRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 30 * time.Second
		tr, obs := writeBlocked(t, limit)
		start := time.Now()
		done := shutdownReturns(tr)

		// Held for the whole of the bound but its last nanosecond: the recording is still pending, so shutdown waits.
		time.Sleep(limit - time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("shutdown returned while a response that was already written had not been recorded")
		default:
		}

		obs.unblock()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("shutdown did not return once the recording finished")
		}
		if elapsed := time.Since(start); elapsed != limit-time.Nanosecond {
			t.Fatalf("shutdown took %v after the recording finished; it must not wait out the bound once drained", elapsed)
		}
		if got := obs.written(); len(got) != 1 || got[0] != "req-1" {
			t.Fatalf("the response is in the trace when shutdown returns: %v", got)
		}
		if got := obs.all(); len(got) != 0 {
			t.Fatalf("a drained shutdown is not a defect: %v", got)
		}
		// The drain timer was stopped: running past the bound adds no defect.
		time.Sleep(2 * limit)
		synctest.Wait()
		if got := obs.all(); len(got) != 0 {
			t.Fatalf("a drained shutdown reported a defect when its bound passed: %v", got)
		}
	})
}

// If the wait runs out the trace may be missing a delivered response, so it must fail rather than end as
// if complete, and shutdown must still return. The bound is exact: held one nanosecond before it, released at it, once.
func TestShutdownThatGivesUpFailsTheObservationInsteadOfCompletingIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 100 * time.Millisecond
		tr, obs := writeBlocked(t, limit)
		start := time.Now()
		done := shutdownReturns(tr)

		time.Sleep(limit - time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("shutdown gave up before its bound")
		default:
		}
		if got := obs.all(); len(got) != 0 {
			t.Fatalf("a defect was reported before the bound: %v", got)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("shutdown hung on a write that never finished")
		}
		if elapsed := time.Since(start); elapsed != limit {
			t.Fatalf("shutdown gave up after %v, want exactly %v", elapsed, limit)
		}
		got := obs.all()
		if len(got) != 1 || !strings.Contains(got[0].Error(), "still being recorded") {
			t.Fatalf("giving up is reported as a defect, which fails the recorder: %v", got)
		}
	})
}

// A recording that finishes just inside the limit is not a failure.
func TestARecordingThatFinishesInsideTheLimitIsNotADefect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 5 * time.Second
		tr, obs := writeBlocked(t, limit)
		done := shutdownReturns(tr)
		time.Sleep(limit - time.Nanosecond)
		obs.unblock()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("shutdown did not return once the recording finished one nanosecond inside the limit")
		}
		time.Sleep(limit)
		synctest.Wait()

		if got := obs.all(); len(got) != 0 {
			t.Fatalf("no defect when the recording completed in time: %v", got)
		}
		if got := obs.written(); len(got) != 1 {
			t.Fatalf("the response was recorded: %v", got)
		}
	})
}

// stuckConn is a connection whose write does not return, close or no close, until released.
type stuckConn struct {
	net.Conn
	release chan struct{}
}

func (s *stuckConn) Write(p []byte) (int, error) {
	<-s.release
	return len(p), nil
}

// A write on a connection nobody observes records nothing, so it is not waited for.
//
// It runs in a synctest bubble: the write is stuck, every goroutine is durably blocked, and shutdown must have returned without
// a nanosecond of virtual time passing, so waiting out the drain bound (the only way it could return) fails it.
func TestAWriteOnAnUnobservedConnectionIsNotWaitedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.Observe(&recordingObserver{})
		near, far := net.Pipe()
		defer far.Close()
		stuck := &stuckConn{Conn: near, release: make(chan struct{})}
		defer close(stuck.release)
		c := &tconn{Conn: stuck, t: tr, lost: make(chan struct{})} // not observed
		tr.mu.Lock()
		tr.conns[c] = struct{}{}
		tr.mu.Unlock()
		go func() { _, _ = c.Write(apiVersionsResponse(1)) }()
		synctest.Wait()

		start := time.Now()
		done := shutdownReturns(tr)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("shutdown waited for a write nothing would record")
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("shutdown took %v of waiting for a write nothing would record", elapsed)
		}
	})
}

// A connection can close between kfake reading a request off it and the loop handling that request: a
// broker is removed (or a client leaves) with a request in flight. The request is still handled, so it is
// attributed to its closed connection's frame, its response finds the connection gone, and nothing fails.
func TestARequestInFlightWhenItsConnectionClosesIsAttributedAndItsResponseIsNotADefect(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(5, "in-flight"))

	_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
	stageAny(tr, produceRequest("in-flight"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("a request that was read before its connection closed is attributable: %v", got)
	}
	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 5)); err == nil {
		t.Fatal("the response was written to a closed connection")
	}
	if got := d.all(); len(got) != 0 {
		t.Fatalf("the response to a request on a closed connection is not an unattributable response: %v", got)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.byRequest) != 0 {
		t.Fatal("a request on a closed connection can no longer be acted on, and nothing would ever remove its entry")
	}
}

func TestAFrameOfAClosedConnectionIsAttributedToOneRequestOnly(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(1, "once"))
	_ = c.Close()

	stageAny(tr, produceRequest("once"))
	tr.bind("req-1")
	// kfake names the same connection and position again: the frame was attributed already, so nothing holds this request.
	tr.identify = func() (kfake.RequestInfo, bool) { return kfake.RequestInfo{Conn: c, Seq: 0, CorrelationID: 1}, true }
	tr.stage(produceRequest("once"))
	tr.identify = nil
	tr.bind("req-2")

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "no connection holds the request") {
		t.Fatalf("the second request has no frame at all, and that must still fail closed: %v", got)
	}
}

// Read returns the bytes to kfake and collects them in two steps, so a connection can close between them:
// the request is then handled although the connection was already closed when its frame was collected.
func TestARequestWhoseBytesWereReadBeforeTheCloseButCollectedAfterItIsStillAttributed(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)

	_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved}) // the removal, with nothing collected yet
	c.collect(produceFrame(3, "late"))                          // Read's second step, after the close

	stageAny(tr, produceRequest("late"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("a request handed to kfake by a read that preceded the close is attributable: %v", got)
	}
	if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 3)); err == nil {
		t.Fatal("the response was written to a closed connection")
	}
	if got := d.all(); len(got) != 0 {
		t.Fatalf("its response is not an unattributable response: %v", got)
	}
}

// Every closed connection can have one request in flight, however many connections a cluster has.
func TestEveryClosedConnectionKeepsItsInFlightRequestWhateverTheirNumber(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	const connections = 200
	for i := 0; i < connections; i++ {
		c := observedConn(t, tr)
		c.collect(produceFrame(1, fmt.Sprintf("request-%d", i)))
		_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
	}
	for i := 0; i < connections; i++ {
		stageAny(tr, produceRequest(fmt.Sprintf("request-%d", i)))
		tr.bind(fmt.Sprintf("req-%d", i))
	}
	if got := d.all(); len(got) != 0 {
		t.Fatalf("each of %d in-flight requests has its own frame: %d defects, first %v", connections, len(got), got[0])
	}
}

// The capacity is explicit: past it nothing is evicted, and the session is told why.
func TestTheCapacityForRequestsInFlightOnClosedConnectionsIsReportedNotSilentlyExceeded(t *testing.T) {
	tr := newTransport()
	tr.orphanLimit = 3
	d := &defects{}
	tr.Observe(d)
	for i := 0; i < 5; i++ {
		c := observedConn(t, tr)
		c.collect(produceFrame(1, fmt.Sprintf("request-%d", i)))
		_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
	}
	got := d.all()
	if len(got) != 2 || !strings.Contains(got[0].Error(), "more than 3 requests are in flight on closed connections") {
		t.Fatalf("the two frames beyond the capacity must be reported: %v", got)
	}
	for i := 0; i < 3; i++ {
		stageAny(tr, produceRequest(fmt.Sprintf("request-%d", i)))
		tr.bind(fmt.Sprintf("req-%d", i))
	}
	if len(d.all()) != 2 {
		t.Fatalf("the frames within the capacity were all kept: %v", d.all())
	}
}

// The frame of a request kfake may still handle is in the live connections or in the orphans at every instant
// of a close, never in neither: that is what makes a request staged at any moment attributable. The invariant
// is read under the transport's lock, as stage reads it, while a monitor competes with the close for it.
func TestTheFrameOfAClosingConnectionIsNeverInNeitherRegistry(t *testing.T) {
	for i := 0; i < 2000; i++ {
		tr := newTransport()
		tr.Observe(&defects{})
		c := observedConn(t, tr)
		c.collect(produceFrame(1, fmt.Sprintf("racing-%d", i)))
		frame := c.queue[0]

		stop := make(chan struct{})
		violated := make(chan string, 1)
		monitored := make(chan struct{})
		running := make(chan struct{})
		go func() {
			defer close(monitored)
			close(running)
			for {
				tr.mu.Lock()
				_, live := tr.conns[c]
				orphaned := false
				for _, f := range tr.orphans {
					orphaned = orphaned || f == frame
				}
				tr.mu.Unlock()
				if !live && !orphaned {
					select {
					case violated <- "the frame is in neither the live connections nor the orphans":
					default:
					}
					return
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
		<-running
		_ = c.closeBecause(&closeCause{reason: CloseBrokerRemoved})
		close(stop)
		<-monitored
		select {
		case why := <-violated:
			t.Fatalf("iteration %d: %s", i, why)
		default:
		}
	}
}

// orderObserver keeps the order in which a response and the close of its connection are recorded, and holds the response's
// recording until the test releases it.
type orderObserver struct {
	defects
	mu      sync.Mutex
	order   []string
	entered chan struct{}
	release chan struct{}
}

func (o *orderObserver) ResponseWritten(requestID, conn string, _ *int16, _ *ResponseErrors, _ int, _ uint64) {
	close(o.entered) // the socket write has returned: the peer could read the response and close
	<-o.release
	o.mu.Lock()
	defer o.mu.Unlock()
	o.order = append(o.order, "written "+requestID)
}

func (o *orderObserver) ConnectionClosed(requestID, conn string, _ CloseReason, _ uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.order = append(o.order, "closed "+conn)
}

func (o *orderObserver) recorded() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.order...)
}

// A peer that closes between the successful socket write of a response and the recording of that response must not be recorded
// as having closed first: the trace would say a response was written to a connection already closed, which no event order may
// claim (a recorded response is always followed by the close that follows it, exactly once).
func TestAPeerCloseBetweenTheSocketWriteAndTheRecordingOfAResponseIsRecordedAfterIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		obs := &orderObserver{entered: make(chan struct{}), release: make(chan struct{})}
		t.Cleanup(func() {
			select {
			case <-obs.release:
			default:
				close(obs.release)
			}
		})
		tr.Observe(obs)
		c := observedConn(t, tr)
		c.collect(apiVersionsFrame(1))
		stageAny(tr, apiVersionsRequest())
		tr.bind("req-1")

		written := make(chan struct{})
		go func() { _, _ = c.Write(apiVersionsResponse(1)); close(written) }()
		<-obs.entered

		_ = c.Close() // the peer's close arrives while the recording is suspended
		synctest.Wait()
		if got := obs.recorded(); len(got) != 0 {
			t.Fatalf("nothing is recorded while the response's recording is pending, got %v", got)
		}

		close(obs.release)
		synctest.Wait()
		select {
		case <-written:
		default:
			t.Fatal("the write never finished")
		}
		got := obs.recorded()
		if len(got) != 2 || got[0] != "written req-1" || got[1] != "closed "+c.id {
			t.Fatalf("the response is recorded, then the close, once: %v", got)
		}
		_ = c.Close()
		synctest.Wait()
		if again := obs.recorded(); len(again) != 2 {
			t.Fatalf("a second close records nothing: %v", again)
		}
	})
}
