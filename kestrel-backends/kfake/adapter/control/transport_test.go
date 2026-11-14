package control_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The transport view (#45): what the backend records about responses and connections, and the loss of
// an acknowledgment after the request was applied. Everything here goes over the wire from an
// unmodified kgo client, and the log is read by a consumer, because only a consumer can show that a
// request was applied.

func disconnect() *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_Disconnect_{Disconnect: &wire.RuleAction_Disconnect{}}}
}

func (h *harness) arm(id string, rule *wire.FaultRule) {
	h.t.Helper()
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: id, Rule: rule}); err != nil {
		h.t.Fatal(err)
	}
}

// logOf reads the whole log of partition 0 of topic t from the start.
func logOf(t *testing.T, addrs []string) []string {
	t.Helper()
	consumer, err := kgo.NewClient(kgo.SeedBrokers(addrs...),
		kgo.ConsumeTopics("t"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var values []string
	consumer.PollRecords(ctx, 100).EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
	return values
}

func byID(events []*wire.ScenarioEvent) map[string]*wire.ScenarioEvent {
	m := make(map[string]*wire.ScenarioEvent, len(events))
	for _, ev := range events {
		m[ev.EventId] = ev
	}
	return m
}

func causeOf(t *testing.T, events []*wire.ScenarioEvent, ev *wire.ScenarioEvent) *wire.ScenarioEvent {
	t.Helper()
	cause, ok := byID(events)[ev.GetCausedBy()]
	if !ok {
		t.Fatalf("%v names a cause that is not in the stream: %q", ev, ev.GetCausedBy())
	}
	if cause.Sequence >= ev.Sequence {
		t.Fatalf("a cause is recorded before its effect: %v then %v", cause, ev)
	}
	return cause
}

// produceRequestID is the id of the Produce request in events.
func produceRequestID(t *testing.T, events []*wire.ScenarioEvent) string {
	t.Helper()
	ro := produceRequestObserved(events)
	if ro == nil {
		t.Fatalf("no Produce was observed: %v", events)
	}
	return ro.GetRequestObserved().RequestId
}

// closeAndCollect subscribes from the first event, runs act, closes the session, and returns every
// event up to the end of the stream: the whole trace of a closed session.
func (h *harness) closeAndCollect(id string, act func()) []*wire.ScenarioEvent {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stream := h.observe(ctx, id, int64(1), 1<<20)
	if first, err := stream.Recv(); err != nil || first.GetSubscribed() == nil {
		h.t.Fatalf("Subscribed first: %v (%v)", first, err)
	}
	act()
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: id}); err != nil {
		h.t.Fatal(err)
	}
	var events []*wire.ScenarioEvent
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return events
		}
		if err != nil {
			h.t.Fatalf("after %d events: %v", len(events), err)
		}
		events = append(events, msg.GetEvent())
	}
}

// untilConnectionClosed stops at the first ConnectionClosed.
func untilConnectionClosed(ev *wire.ScenarioEvent) bool { return ev.GetConnectionClosed() != nil }

// untilResponseToProduce stops at the ResponseWritten for the first Produce observed.
func untilResponseToProduce() func(*wire.ScenarioEvent) bool {
	var produceID string
	return func(ev *wire.ScenarioEvent) bool {
		if ro := ev.GetRequestObserved(); ro != nil && ro.ApiKey == 0 && produceID == "" {
			produceID = ro.RequestId
		}
		rw := ev.GetResponseWritten()
		return rw != nil && rw.RequestId == produceID
	}
}

func TestAResponseIsRecordedForItsRequestAndCausedByIt(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if err := produce(newProducer(t, started.BootstrapAddresses), "x"); err != nil {
		t.Fatal(err)
	}

	events := h.collectUntil("s1", untilResponseToProduce())

	written := events[len(events)-1]
	if written.GetResponseWritten().RequestId != produceRequestID(t, events) {
		t.Fatalf("the response names its request: %v", written)
	}
	if cause := causeOf(t, events, written); cause.GetRequestObserved() == nil ||
		cause.GetRequestObserved().RequestId != written.GetResponseWritten().RequestId {
		t.Fatalf("an ordinary response is caused by its own RequestObserved, got %v", cause)
	}
	if written.GetResponseWritten().ErrorCode != nil {
		t.Fatalf("the error is optional and an ordinary response does not report one: %v", written)
	}
}

func TestAnErrorTheBackendAnsweredWithIsReportedAndCausedByTheFault(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(7)))
	_ = produce(newProducer(t, started.BootstrapAddresses), "x")

	events := h.collectUntil("s1", untilResponseToProduce())

	written := events[len(events)-1]
	if code := written.GetResponseWritten().ErrorCode; code == nil || *code != 7 {
		t.Fatalf("the answer carried error 7: %v", written)
	}
	if cause := causeOf(t, events, written); cause.GetFaultApplied() == nil {
		t.Fatalf("a response a fault produced is caused by that fault, got %v", cause)
	}
}

func TestAClientClosingItsConnectionIsRecordedAsThePeerWithoutACause(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if err := produce(producer, "x"); err != nil {
		t.Fatal(err)
	}
	producer.Close()

	events := h.collectUntil("s1", untilConnectionClosed)

	closed := events[len(events)-1]
	if closed.GetConnectionClosed().Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_PEER {
		t.Fatalf("the client closed it: %v", closed)
	}
	if closed.GetCausedBy() != "" || closed.GetConnectionClosed().RequestId != nil {
		t.Fatalf("a close without a fault is tied to nothing: %v", closed)
	}
}

func TestADisconnectBeforeApplyIsRecordedAsClosedByTheFaultThatClosedIt(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, disconnect()))
	if err := produce(newProducer(t, started.BootstrapAddresses), "x"); err == nil {
		t.Fatal("the produce must fail")
	}

	events := h.collectUntil("s1", untilConnectionClosed)

	closed := events[len(events)-1]
	if closed.GetConnectionClosed().Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT {
		t.Fatalf("a fault closed it: %v", closed)
	}
	if cause := causeOf(t, events, closed); cause.GetFaultApplied() == nil {
		t.Fatalf("the close names the fault, got %v", cause)
	}
	if id := closed.GetConnectionClosed().RequestId; id == nil || *id != produceRequestID(t, events) {
		t.Fatalf("the close is tied to the request the fault hit: %v", closed)
	}
	for _, ev := range events {
		if ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == produceRequestID(t, events) {
			t.Fatalf("a request that was disconnected before apply has no response: %v", ev)
		}
	}
	if values := logOf(t, started.BootstrapAddresses); len(values) != 0 {
		t.Fatalf("a disconnect before apply must leave no record, the log holds %v", values)
	}
}

func TestADisconnectAfterApplyAppliesTheRequestAndLosesItsAcknowledgment(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, disconnect()))
	if err := produce(newProducer(t, started.BootstrapAddresses), "applied-but-unacknowledged"); err == nil {
		t.Fatal("the client must not be acknowledged: its connection was lost")
	}

	// 1. The request was applied: a consumer reads it.
	if values := logOf(t, started.BootstrapAddresses); len(values) != 1 || values[0] != "applied-but-unacknowledged" {
		t.Fatalf("the request must have been applied exactly once, the log holds %v", values)
	}

	// 2. The observations say exactly that: applied, then the acknowledgment lost, and no response.
	events := h.collectUntil("s1", untilConnectionClosed)
	id := produceRequestID(t, events)
	var observed, matched, applied, closed *wire.ScenarioEvent
	for _, ev := range events {
		switch {
		case ev.GetRequestObserved() != nil && ev.GetRequestObserved().RequestId == id:
			observed = ev
		case ev.GetRuleMatched() != nil && ev.GetRuleMatched().RequestId == id:
			matched = ev
		case ev.GetFaultApplied() != nil && ev.GetFaultApplied().RequestId == id:
			applied = ev
		case ev.GetConnectionClosed() != nil:
			closed = ev
		case ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == id:
			t.Fatalf("a response that was withheld must not be recorded as written: %v", ev)
		}
	}
	if observed == nil || matched == nil || applied == nil || closed == nil {
		t.Fatalf("the request, its match, the fault and the close are all recorded: %v", events)
	}
	if !(observed.Sequence < matched.Sequence && matched.Sequence < applied.Sequence && applied.Sequence < closed.Sequence) {
		t.Fatalf("per-request order: observed, matched, applied, closed: %d %d %d %d",
			observed.Sequence, matched.Sequence, applied.Sequence, closed.Sequence)
	}
	if applied.GetFaultApplied().Phase != wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE ||
		applied.GetFaultApplied().ActionKind != "disconnect" {
		t.Fatalf("the fault is recorded at its phase: %v", applied)
	}
	if closed.GetConnectionClosed().Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT ||
		closed.GetCausedBy() != applied.EventId {
		t.Fatalf("the close is the fault's: %v", closed)
	}
}

func TestAnIdempotentProducerRecoversFromALostAcknowledgmentWithoutADuplicate(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, disconnect()))
	// A client that retries, as any production client does; idempotence is what makes the retry safe.
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	if err := produce(cl, "once"); err != nil {
		t.Fatalf("the retry must recover: %v", err)
	}

	if values := logOf(t, started.BootstrapAddresses); len(values) != 1 {
		t.Fatalf("the retry of an applied request is deduplicated, the log holds %v", values)
	}
	events := h.closeAndCollect("s1", func() {})
	var lost, retried int
	for _, ev := range events {
		if ev.GetConnectionClosed() != nil &&
			ev.GetConnectionClosed().Reason == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT {
			lost++
		}
		if rw := ev.GetResponseWritten(); rw != nil {
			if ro := byID(events)[ev.GetCausedBy()]; ro != nil && ro.GetRequestObserved() != nil && ro.GetRequestObserved().ApiKey == 0 {
				retried++
			}
		}
	}
	if lost != 1 || retried != 1 {
		t.Fatalf("one acknowledgment was lost and the retry was acknowledged: lost=%d acknowledged produces=%d in %v", lost, retried, events)
	}
}

func TestAnAfterApplyFaultOnARequestNobodyAnswersNeverFires(t *testing.T) {
	// An acks=0 Produce has no response to lose, so the fault is matched and applies nothing, and
	// nothing is recorded as applied: the stream does not claim a loss that did not happen.
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("r1", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, disconnect()))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"),
		kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := produce(cl, "fire-and-forget"); err != nil {
		t.Fatal(err)
	}
	if err := produce(newProducer(t, started.BootstrapAddresses), "marker"); err != nil {
		t.Fatal(err)
	}

	events := h.closeAndCollect("s1", func() {})
	for _, ev := range events {
		if ev.GetFaultApplied() != nil {
			t.Fatalf("nothing was lost, so no fault is applied: %v", ev)
		}
	}
}

func TestOpenConnectionsAreRecordedAsClosedByShutdownBeforeTheStreamEnds(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if err := produce(producer, "x"); err != nil {
		t.Fatal(err)
	}
	events := h.closeAndCollect("s1", func() {})

	var closes []*wire.ScenarioEvent
	for _, ev := range events {
		if ev.GetConnectionClosed() != nil {
			closes = append(closes, ev)
		}
	}
	if len(closes) == 0 {
		t.Fatalf("the open connection is recorded as closed before the stream ends: %v", events)
	}
	for _, c := range closes {
		if c.GetConnectionClosed().Reason != wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_SHUTDOWN {
			t.Fatalf("the backend closed it when the session ended: %v", c)
		}
	}
}

func TestTheBackendsOwnProbeConnectionsAreNeverRecorded(t *testing.T) {
	// Starting a session asks each broker for its API versions over a connection that closes at
	// once. That is the backend checking itself, not the system under test.
	h := newHarness(t, control.Options{})
	h.start("s1", spec(2, nil))

	events := h.closeAndCollect("s1", func() {})
	for _, ev := range events {
		t.Errorf("a session nothing connected to records nothing but its own arming: %v", ev)
	}
}

// --- ambiguity that is tolerated and recorded as unknown (#71) ---

// apiVersionsBytes is a complete ApiVersions v3 request frame, byte-identical whoever sends it.
func apiVersionsBytes(corr int32) []byte {
	req := kmsg.NewPtrApiVersionsRequest()
	req.SetVersion(3)
	req.ClientSoftwareName = "kestrel-stress"
	req.ClientSoftwareVersion = "1"
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	header = append(header, 0)                             // tagged fields
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

// readFrame reads one response frame.
func readFrame(c net.Conn) error {
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	var size [4]byte
	if _, err := io.ReadFull(c, size[:]); err != nil {
		return err
	}
	_, err := io.ReadFull(c, make([]byte, binary.BigEndian.Uint32(size[:])))
	return err
}

// Many pairs of connections send a byte-identical ApiVersions at the same moment, which is the collision
// that used to fail the session. The session must go on, and every such request must be either attributed
// (its response recorded) or marked as unattributed: never silently without a response, never answered
// with someone else's, and never failing the recorder. Which of the two it is depends on timing, so the
// invariant is what is asserted, over enough rounds that the unattributed case occurs.
func TestSimultaneousIdenticalApiVersionsNeverFailTheSessionAndAreAttributedOrMarked(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	const rounds = 60

	events := h.closeAndCollect("s1", func() {
		for round := 0; round < rounds; round++ {
			a, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			b, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			frame := apiVersionsBytes(7)
			var wg sync.WaitGroup
			for _, c := range []net.Conn{a, b} {
				wg.Add(1)
				go func(c net.Conn) {
					defer wg.Done()
					if _, err := c.Write(frame); err != nil {
						t.Error(err)
						return
					}
					if err := readFrame(c); err != nil {
						t.Error(err)
					}
				}(c)
			}
			wg.Wait()
			_ = a.Close()
			_ = b.Close()
		}
	})

	responded := map[string]bool{}
	for _, ev := range events {
		if ev.GetResponseWritten() != nil {
			responded[ev.GetCausedBy()] = true
		}
	}
	var requests, marked int
	for _, ev := range events {
		ro := ev.GetRequestObserved()
		if ro == nil || ro.ApiKey != 18 || ro.GetApiVersion() != 3 {
			continue
		}
		requests++
		switch {
		case ro.ResponseAttributionUnknown:
			marked++
			if responded[ev.EventId] {
				t.Fatalf("a request marked as unattributed was also given a response: %v", ev)
			}
		case !responded[ev.EventId]:
			t.Fatalf("an attributed request has no recorded response, which would read as never answered: %v", ev)
		}
	}
	if requests != 2*rounds {
		t.Fatalf("every one of the %d requests is recorded, got %d", 2*rounds, requests)
	}
	if marked == 0 {
		// The invariant above would hold vacuously. The deterministic guarantee that ambiguity is
		// tolerated lives in the transport tests; this test exists to exercise it against a real cluster,
		// so a scheduling change that stopped producing collisions must fail it, not pass it.
		t.Fatalf("none of the %d requests collided, so the ambiguous path was not exercised", requests)
	}
	t.Logf("%d requests, %d marked as unattributed, %d attributed", requests, marked, requests-marked)
}
