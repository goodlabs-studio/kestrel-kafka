package cluster

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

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
func (d *defects) ConnectionStalled(string, string, uint64) {}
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

func TestTwoConnectionsHoldingIdenticalRequestsAreNeverAttributedByGuessing(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "same"))
	b.collect(produceFrame(1, "same"))

	tr.stage(produceRequest("same"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "cannot be attributed to one of them") {
		t.Fatalf("an ambiguous request must be reported as a defect, got %v", got)
	}
	for _, c := range []*tconn{a, b} {
		if c.queue[0].claimed || c.queue[0].requestID != "" {
			t.Fatal("neither connection may be claimed when the request could be either")
		}
	}
	// An after-apply fault for that request cannot take effect on either connection.
	applied := false
	tr.Withhold("req-1", func() uint64 { applied = true; return 1 })
	for _, c := range []*tconn{a, b} {
		if _, err := c.Write(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 4), 1)); err != nil {
			t.Fatalf("the response is passed through unharmed: %v", err)
		}
	}
	if applied {
		t.Fatal("an ambiguous fault must not be applied, let alone reported as applied")
	}
}

func TestADistinctRequestIsStillAttributedToItsOwnConnection(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(produceFrame(1, "one"))
	b.collect(produceFrame(1, "two"))

	tr.stage(produceRequest("two"))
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

// --- ambiguity that is tolerated, and recorded as unknown (#71) ---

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

func observedPair(t *testing.T) (*Transport, *recordingObserver, *tconn, *tconn) {
	t.Helper()
	tr := newTransport()
	obs := &recordingObserver{}
	tr.Observe(obs)
	a, b := observedConn(t, tr), observedConn(t, tr)
	a.collect(apiVersionsFrame(1))
	b.collect(apiVersionsFrame(1))
	return tr, obs, a, b
}

func TestTwoIdenticalApiVersionsAreToleratedAndMarkedUnattributed(t *testing.T) {
	tr, obs, a, b := observedPair(t)

	tr.stage(apiVersionsRequest())
	if !tr.CurrentRequestAmbiguous() {
		t.Fatal("the request must be reported as unattributed to the engine")
	}
	tr.bind("req-1")

	if got := obs.all(); len(got) != 0 {
		t.Fatalf("a tolerated ambiguity is not a defect: %v", got)
	}
	if tr.CurrentRequestAmbiguous() {
		t.Fatal("the mark belongs to one request and is cleared when it is bound")
	}
	for _, c := range []*tconn{a, b} {
		if c.queue[0].claimed || c.queue[0].requestID != "" {
			t.Fatal("neither connection may be claimed")
		}
		if !c.queue[0].ambiguous {
			t.Fatal("both frames are marked, so their responses are recognized as deliberately unattributed")
		}
	}
	if _, ok := tr.CurrentRequestBytes(); ok {
		t.Fatal("no size is reported for a request no frame was claimed for")
	}
}

func TestTheResponsesOfTolerantlyAmbiguousRequestsArePassedThroughNeverRecordedAndNeverADefect(t *testing.T) {
	tr, obs, a, b := observedPair(t)
	tr.stage(apiVersionsRequest())
	tr.bind("req-1")

	for _, c := range []*tconn{a, b} {
		resp := apiVersionsResponse(1)
		if n, err := c.Write(resp); err != nil || n != len(resp) {
			t.Fatalf("the response is written unharmed: %d, %v", n, err)
		}
	}

	if got := obs.written(); len(got) != 0 {
		t.Fatalf("a response must not be recorded against a request it cannot be tied to: %v", got)
	}
	if got := obs.all(); len(got) != 0 {
		t.Fatalf("an unattributed response of a tolerated request is not a defect: %v", got)
	}
}

func TestAnApiVersionsHeldByOneConnectionIsFullyAttributedAndNotMarked(t *testing.T) {
	tr := newTransport()
	obs := &recordingObserver{}
	tr.Observe(obs)
	a, _ := observedConn(t, tr), observedConn(t, tr)
	a.collect(apiVersionsFrame(1))

	tr.stage(apiVersionsRequest())
	if tr.CurrentRequestAmbiguous() {
		t.Fatal("a request with one holder is not ambiguous")
	}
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

func TestATransportFaultForATolerantlyAmbiguousRequestFailsClosed(t *testing.T) {
	for name, act := range map[string]func(tr *Transport){
		"withhold": func(tr *Transport) {
			tr.Withhold("req-1", func() uint64 { t.Fatal("must never be applied"); return 1 })
		},
		"close because": func(tr *Transport) { tr.CloseBecause("req-1", 3) },
		"answered by":   func(tr *Transport) { tr.AnsweredBy("req-1", 3, 7) },
	} {
		tr, obs, a, b := observedPair(t)
		tr.stage(apiVersionsRequest())
		tr.bind("req-1")

		act(tr)

		if got := obs.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "could not be attributed") {
			t.Errorf("%s: a transport action on an unattributed request must fail closed, got %v", name, got)
		}
		for _, c := range []*tconn{a, b} {
			if c.cause != nil {
				t.Errorf("%s: no connection may be tagged for a fault", name)
			}
		}
	}
}

// The tolerance is for ApiVersions and Metadata only: the same collision on any other API keeps failing closed.
func TestTheToleranceIsNarrowAndEveryOtherApiStillFailsClosed(t *testing.T) {
	tolerated := map[int16]bool{int16(kmsg.ApiVersions): true, int16(kmsg.Metadata): true}
	for key := int16(0); key <= 100; key++ {
		if tolerableAmbiguity(key) != tolerated[key] {
			t.Errorf("API %d: tolerated is %v, want %v", key, tolerableAmbiguity(key), tolerated[key])
		}
	}
}

// A producer and a consumer that refresh the same topics together send byte-identical Metadata. That is
// tolerated like ApiVersions: nothing is claimed, the request is recorded as unattributed, no defect.
func TestTwoIdenticalMetadataRequestsAreToleratedAndMarkedUnattributed(t *testing.T) {
	tr := newTransport()
	obs := &recordingObserver{}
	tr.Observe(obs)
	a, b := observedConn(t, tr), observedConn(t, tr)
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(12)
	topic := kmsg.NewMetadataRequestTopic()
	name := "recovery-topic"
	topic.Topic = &name
	req.Topics = append(req.Topics, topic)
	frame := func(corr int32) []byte {
		header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
		header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
		header = binary.BigEndian.AppendUint32(header, uint32(corr))
		header = binary.BigEndian.AppendUint16(header, 0xffff)
		header = append(header, 0) // tagged fields
		body := req.AppendTo(nil)
		return append(binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body))), append(header, body...)...)
	}
	a.collect(frame(1))
	b.collect(frame(1))

	tr.stage(req)
	if !tr.CurrentRequestAmbiguous() {
		t.Fatal("the request must be reported as unattributed to the engine")
	}
	tr.bind("req-1")

	if got := obs.all(); len(got) != 0 {
		t.Fatalf("a tolerated ambiguity is not a defect: %v", got)
	}
	for _, c := range []*tconn{a, b} {
		if c.queue[0].claimed || c.queue[0].requestID != "" {
			t.Fatal("neither connection may be claimed when the request could be either")
		}
	}
}

// A frame tolerated as ambiguous for one request can be the only one left for a later request: the
// other connection's frame was answered in between. The later request is then attributable after all, and
// its response must be recorded, not passed through as if it were still unattributed.
func TestAFrameToleratedEarlierIsAttributedWhenItBecomesTheOnlyHolderOfALaterRequest(t *testing.T) {
	tr, obs, a, b := observedPair(t)

	tr.stage(apiVersionsRequest()) // both connections hold it: tolerated, both frames marked
	tr.bind("req-1")
	if _, err := a.Write(apiVersionsResponse(1)); err != nil { // the first of them is answered
		t.Fatal(err)
	}

	b2 := b.queue[0]
	tr.stage(apiVersionsRequest()) // now only b's frame is left: it is that request's
	if tr.CurrentRequestAmbiguous() {
		t.Fatal("a single remaining holder is not ambiguous")
	}
	tr.bind("req-2")
	if !b2.claimed || b2.ambiguous || b2.requestID != "req-2" {
		t.Fatalf("the frame must be claimed, with its ambiguity cleared: claimed=%v ambiguous=%v id=%q", b2.claimed, b2.ambiguous, b2.requestID)
	}
	if _, err := b.Write(apiVersionsResponse(1)); err != nil {
		t.Fatal(err)
	}

	if got := obs.written(); len(got) != 1 || got[0] != "req-2" {
		t.Fatalf("req-2 was attributed, so its response is recorded for it, and req-1's never is: %v", got)
	}
	if len(obs.all()) != 0 {
		t.Fatalf("unexpected defects: %v", obs.all())
	}
}

// --- the tracking of ambiguous requests is bounded by the frames that are live (#71 review) ---

func trackedAmbiguous(tr *Transport) int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return len(tr.ambiguous)
}

func TestTrackingOfAmbiguousRequestsEndsWhenTheirFramesAreAnswered(t *testing.T) {
	tr := newTransport()
	tr.Observe(&recordingObserver{})
	for i := 0; i < 300; i++ {
		a, b := observedConn(t, tr), observedConn(t, tr)
		a.collect(apiVersionsFrame(1))
		b.collect(apiVersionsFrame(1))
		tr.stage(apiVersionsRequest())
		tr.bind(fmt.Sprintf("req-%d", i))
		if trackedAmbiguous(tr) != 1 {
			t.Fatalf("round %d: the request is tracked while its frames are live: %d", i, trackedAmbiguous(tr))
		}
		for _, c := range []*tconn{a, b} {
			if _, err := c.Write(apiVersionsResponse(1)); err != nil {
				t.Fatal(err)
			}
		}
		if trackedAmbiguous(tr) != 0 {
			t.Fatalf("round %d: tracking outlived the frames it was for: %d entries", i, trackedAmbiguous(tr))
		}
	}
}

func TestTrackingOfAnAmbiguousRequestEndsWhenItsConnectionsClose(t *testing.T) {
	tr, _, a, b := observedPair(t)
	tr.stage(apiVersionsRequest())
	tr.bind("req-1")
	if trackedAmbiguous(tr) != 1 {
		t.Fatalf("tracked while live: %d", trackedAmbiguous(tr))
	}

	_ = a.Close()
	if trackedAmbiguous(tr) != 1 {
		t.Fatal("one of its frames is still live, so the request must still be tracked: it could still be that one")
	}
	_ = b.Close()
	if trackedAmbiguous(tr) != 0 {
		t.Fatalf("every frame it could have been is gone, got %d entries", trackedAmbiguous(tr))
	}
}

// A request that is not yet answered is never forgotten, however many other requests pass: a bounded
// cache would silently permit the unsafe action this tracking exists to refuse.
func TestAnAmbiguousRequestIsNotForgottenWhileItsFramesAreLiveWhateverElsePasses(t *testing.T) {
	tr, obs, a, b := observedPair(t)
	tr.stage(apiVersionsRequest())
	tr.bind("req-1")

	for i := 0; i < 500; i++ {
		c := observedConn(t, tr)
		c.collect(produceFrame(1, fmt.Sprintf("v%d", i)))
		tr.stage(produceRequest(fmt.Sprintf("v%d", i)))
		tr.bind(fmt.Sprintf("other-%d", i))
	}
	// And other ambiguous requests, which come and go while req-1 stays unanswered: its entry must not be
	// displaced by theirs, nor lost when theirs end.
	for i := 0; i < 200; i++ {
		x, y := observedConn(t, tr), observedConn(t, tr)
		x.collect(apiVersionsFrame(1))
		y.collect(apiVersionsFrame(1))
		tr.stage(apiVersionsRequest())
		tr.bind(fmt.Sprintf("amb-%d", i))
		for _, c := range []*tconn{x, y} {
			if _, err := c.Write(apiVersionsResponse(1)); err != nil {
				t.Fatal(err)
			}
		}
	}

	tr.Withhold("req-1", func() uint64 { t.Fatal("must never be applied"); return 1 })
	if got := obs.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "could not be attributed") {
		t.Fatalf("a fault for it must still fail closed after 700 other requests, got %v", got)
	}

	// The later ambiguous requests overlapped req-1's still-unanswered frames, so they are tracked for as
	// long as those are (it could be either of them). Everything ends together when the frames do, so
	// the tracking is bounded by what is live and never grows once the frames are answered.
	for _, c := range []*tconn{a, b} {
		if _, err := c.Write(apiVersionsResponse(1)); err != nil {
			t.Fatal(err)
		}
	}
	if trackedAmbiguous(tr) != 0 {
		t.Fatalf("every tracked request ended with the frames it could have been, got %d", trackedAmbiguous(tr))
	}
}

// If both frames were answered between staging and binding, there is nothing live to track, and
// registering the request would leave an entry that nothing removes.
func TestAnAmbiguousRequestWhoseFramesWereAnsweredBeforeItWasBoundIsNotTracked(t *testing.T) {
	tr, _, a, b := observedPair(t)
	tr.stage(apiVersionsRequest())
	for _, c := range []*tconn{a, b} {
		if _, err := c.Write(apiVersionsResponse(1)); err != nil {
			t.Fatal(err)
		}
	}

	tr.bind("req-1")

	if trackedAmbiguous(tr) != 0 {
		t.Fatalf("an entry would never be removed: %d", trackedAmbiguous(tr))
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

// writeBlocked starts a response write whose recording blocks, and returns once the socket write is done.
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
	tr.stage(apiVersionsRequest())
	tr.bind("req-1")
	go func() { _, _ = c.Write(apiVersionsResponse(1)) }()
	select {
	case <-obs.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the response was never written")
	}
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
func TestShutdownWaitsForAResponseAlreadyOnTheWireToBeRecorded(t *testing.T) {
	tr, obs := writeBlocked(t, 30*time.Second)
	done := shutdownReturns(tr)

	select {
	case <-done:
		t.Fatal("shutdown returned while a response that was already written had not been recorded")
	case <-time.After(100 * time.Millisecond):
	}

	obs.unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not return once the recording finished")
	}
	if got := obs.written(); len(got) != 1 || got[0] != "req-1" {
		t.Fatalf("the response is in the trace when shutdown returns: %v", got)
	}
	if got := obs.all(); len(got) != 0 {
		t.Fatalf("a drained shutdown is not a defect: %v", got)
	}
}

// If the wait runs out the trace may be missing a delivered response, so it must fail rather than end as
// if complete, and shutdown must still return.
func TestShutdownThatGivesUpFailsTheObservationInsteadOfCompletingIt(t *testing.T) {
	tr, obs := writeBlocked(t, 100*time.Millisecond)

	select {
	case <-shutdownReturns(tr):
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown hung on a write that never finished")
	}

	got := obs.all()
	if len(got) != 1 || !strings.Contains(got[0].Error(), "still being recorded") {
		t.Fatalf("giving up is reported as a defect, which fails the recorder: %v", got)
	}
}

// A recording that finishes just inside the limit is not a failure.
func TestARecordingThatFinishesInsideTheLimitIsNotADefect(t *testing.T) {
	tr, obs := writeBlocked(t, 5*time.Second)
	done := shutdownReturns(tr)
	time.Sleep(50 * time.Millisecond)
	obs.unblock()
	<-done

	if got := obs.all(); len(got) != 0 {
		t.Fatalf("no defect when the recording completed in time: %v", got)
	}
	if got := obs.written(); len(got) != 1 {
		t.Fatalf("the response was recorded: %v", got)
	}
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
func TestAWriteOnAnUnobservedConnectionIsNotWaitedFor(t *testing.T) {
	tr := newTransport()
	tr.Observe(&recordingObserver{})
	near, far := net.Pipe()
	defer far.Close()
	stuck := &stuckConn{Conn: near, release: make(chan struct{})}
	defer close(stuck.release)
	c := &tconn{Conn: stuck, t: tr} // not observed
	tr.mu.Lock()
	tr.conns[c] = struct{}{}
	tr.mu.Unlock()
	go func() { _, _ = c.Write(apiVersionsResponse(1)) }()
	time.Sleep(50 * time.Millisecond)

	select {
	case <-shutdownReturns(tr):
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown waited for a write nothing would record")
	}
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
	tr.stage(produceRequest("in-flight"))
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

// Byte-identical requests, one on a connection that closed and one on a live connection, cannot be told apart:
// choosing the live one could pin the request, or a fault for it, on a client that did not send it.
func TestAClosedConnectionsFrameAndALiveConnectionsIdenticalOneAreAmbiguousNotResolvedInFavourOfTheLiveOne(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	gone, live := observedConn(t, tr), observedConn(t, tr)
	gone.collect(produceFrame(1, "same"))
	live.collect(produceFrame(1, "same"))
	_ = gone.Close()

	tr.stage(produceRequest("same"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 1 || !strings.Contains(got[0].Error(), "2 connections hold identical") {
		t.Fatalf("the request could be either connection's, and that must fail closed: %v", got)
	}
	if live.queue[0].claimed || live.queue[0].requestID != "" {
		t.Fatal("the live connection must not be claimed when the request could be the closed one's")
	}
}

// A frame that is live and orphaned at once (its connection closed while a request was being staged) is one
// candidate, not two.
func TestAFrameThatIsBothLiveAndOrphanedIsOneCandidate(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(1, "once"))
	tr.mu.Lock()
	tr.orphans = append(tr.orphans, c.queue[0])
	tr.mu.Unlock()

	tr.stage(produceRequest("once"))
	tr.bind("req-1")

	if got := d.all(); len(got) != 0 {
		t.Fatalf("one frame is one candidate: %v", got)
	}
	if !c.queue[0].claimed || c.queue[0].requestID != "req-1" {
		t.Fatal("the request belongs to that frame")
	}
}

func TestAFrameOfAClosedConnectionIsAttributedToOneRequestOnly(t *testing.T) {
	tr := newTransport()
	d := &defects{}
	tr.Observe(d)
	c := observedConn(t, tr)
	c.collect(produceFrame(1, "once"))
	_ = c.Close()

	tr.stage(produceRequest("once"))
	tr.bind("req-1")
	tr.stage(produceRequest("once"))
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

	tr.stage(produceRequest("late"))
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
		tr.stage(produceRequest(fmt.Sprintf("request-%d", i)))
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
		tr.stage(produceRequest(fmt.Sprintf("request-%d", i)))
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
