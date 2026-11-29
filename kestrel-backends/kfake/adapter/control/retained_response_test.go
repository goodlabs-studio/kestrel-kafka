// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A response retained across the peer's close (ADR-0015 amendment, "retention across a peer close", #56), end to end over the control
// protocol: a raw Kafka client decides exactly when to send and how to close (a full close, a half close, a reset), and the trace and the
// release answer are what the assertions read. The default policy stays as section 3a says (the existing tests of hold_test.go); this
// file proves the explicit policy and its negative controls: what is claimed about a write is claimed only from the delivery record.

const retainBoundMillis = 20000

func retainAction(millis uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_WithholdResponse_{WithholdResponse: &wire.RuleAction_WithholdResponse{
		RetainOnPeerCloseMillis: &millis}}}
}

// retainedResponse starts a session whose first Produce response is retained across the peer's close for bound milliseconds, sends the
// Produce on a raw connection, and returns once the response is withheld.
func retainedResponse(t *testing.T, bound uint32) (*harness, *tail, *rawClient, []string, *wire.ScenarioEvent) {
	t.Helper()
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("retain", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(bound)))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "retained"))
	withheld := tl.await("the response is withheld", isWithheld)
	return h, tl, rc, started.BootstrapAddresses, withheld
}

func isClosed(ev *wire.ScenarioEvent) bool { return ev.GetConnectionClosed() != nil }

func deliveryOf(t *testing.T, r *wire.ScenarioEvent_ResponseReleased) *wire.ResponseDelivery {
	t.Helper()
	if r.Delivery == nil {
		t.Fatalf("a retained response that was released carries its delivery: %v", r)
	}
	return r.Delivery
}

// assertNoDeliveryOnATerminatedConnection is the invariant behind every claim below: no ResponseWritten follows the ConnectionClosed of
// the connection of its request in the trace.
func assertNoDeliveryOnATerminatedConnection(t *testing.T, events []*wire.ScenarioEvent) {
	t.Helper()
	connOf := map[string]string{}
	closedAt := map[string]int64{}
	for _, ev := range events {
		if o := ev.GetRequestObserved(); o != nil && o.ConnectionId != nil {
			connOf[o.RequestId] = *o.ConnectionId
		}
		if c := ev.GetConnectionClosed(); c != nil && c.ConnectionId != nil {
			closedAt[*c.ConnectionId] = ev.Sequence
		}
	}
	for _, ev := range events {
		if w := ev.GetResponseWritten(); w != nil {
			if seq, ok := closedAt[connOf[w.RequestId]]; ok && ev.Sequence > seq {
				t.Fatalf("a ResponseWritten (#%d) follows the close (#%d) of its connection: %v", ev.Sequence, seq, summary(events))
			}
		}
	}
}

func hasWritten(events []*wire.ScenarioEvent, request string) bool {
	for _, ev := range events {
		if w := ev.GetResponseWritten(); w != nil && w.RequestId == request {
			return true
		}
	}
	return false
}

// Given a retained response and no close, when it is released, then the delivery is WRITTEN (the socket accepted every byte), the
// client reads the answer, and the release is recorded after the write that it describes.
func TestAReleaseOfARetainedResponseBeforeAnyCloseIsWrittenAndTheClientReadsIt(t *testing.T) {
	h, tl, rc, _, withheld := retainedResponse(t, retainBoundMillis)

	released := h.mustRelease("s1", "retain")

	if len(released.Holds) != 1 || released.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED ||
		released.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
		t.Fatalf("released by request: %v", released)
	}
	d := released.Holds[0].Delivery
	if d == nil || d.Outcome != wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN ||
		d.Attempt != wire.WriteAttempt_WRITE_ATTEMPT_ACCEPTED || d.PeerClose != nil {
		t.Fatalf("no close was observed and the socket accepted every byte: %v", d)
	}
	if corr, err := rc.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("the client reads the answer: %d %v", corr, err)
	}
	ev := tl.await("the release", isReleased)
	r := ev.GetResponseReleased()
	if got := deliveryOf(t, r); got.Outcome != d.Outcome || r.HoldId != withheld.GetResponseWithheld().HoldId {
		t.Fatalf("the event says what the release answer says: %v %v", r, d)
	}
	written := tl.await("a WRITTEN delivery has its ResponseWritten", func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == r.RequestId
	})
	if ev.Sequence >= written.Sequence {
		t.Fatalf("the release is recorded before the response it released")
	}
	assertNoDeliveryOnATerminatedConnection(t, h.closeAndCollect("s1", func() {}))
}

// Given a retained response whose peer closed in order, when it is released, then the close was recorded when it was seen, the
// outcome is PEER_CLOSED(FIN) and no delivery is claimed: no ResponseWritten exists, although the socket was still open to the
// attempt. A repeated release returns the same outcome.
func TestAReleaseAfterThePeerClosedInOrderIsPeerClosedFinWithTheAttemptRecordedAndNoDeliveryClaimed(t *testing.T) {
	h, tl, rc, _, _ := retainedResponse(t, retainBoundMillis)
	rc.closeGracefully()
	tl.await("the peer's close is recorded when it is seen", isClosed)

	first := h.mustRelease("s1", "retain")
	again := h.mustRelease("s1", "retain")

	d := first.Holds[0].Delivery
	if first.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED || d == nil ||
		d.Outcome != wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED ||
		d.PeerClose == nil || *d.PeerClose != wire.PeerCloseKind_PEER_CLOSE_KIND_FIN {
		t.Fatalf("the peer had closed before the write began: %v", first)
	}
	if d.Attempt == wire.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED {
		t.Fatalf("after a FIN the write is attempted (a half-closed peer can still read): %v", d)
	}
	if fmt.Sprint(again.Holds) != fmt.Sprint(first.Holds) {
		t.Fatalf("a repeated release returns the established outcome: %v %v", again, first)
	}
	// Absence and an exact count are claims about the whole trace: it is read to its end, over the closed session, and not as a
	// prefix that the follower had received when the release returned.
	events := h.closeAndCollect("s1", func() {})
	request := first.Holds[0].RequestId
	if hasWritten(events, request) {
		t.Fatalf("no delivery is claimed on a terminated connection: %v", summary(events))
	}
	if n := count(events, isReleased); n != 1 {
		t.Fatalf("exactly one resolution: %d", n)
	}
	assertNoDeliveryOnATerminatedConnection(t, events)
}

// A half-closed peer (it shut down its sending side and still reads) may receive the bytes of the attempt; the outcome is still
// PEER_CLOSED, because the transport reads the same end of stream for a half close and a close and claims nothing about receipt.
func TestAHalfClosedPeerMayReadTheAttemptAndTheOutcomeIsStillPeerClosed(t *testing.T) {
	h, tl, rc, _, _ := retainedResponse(t, retainBoundMillis)
	if err := rc.conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	tl.await("the half close is observed", isClosed)

	released := h.mustRelease("s1", "retain")

	d := released.Holds[0].Delivery
	if d == nil || d.Outcome != wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED ||
		d.PeerClose == nil || *d.PeerClose != wire.PeerCloseKind_PEER_CLOSE_KIND_FIN || d.Attempt != wire.WriteAttempt_WRITE_ATTEMPT_ACCEPTED {
		t.Fatalf("a half close is read as end of stream; the socket accepted the attempt: %v", released)
	}
	if corr, err := rc.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("the half-closed peer reads what was written to it: %d %v", corr, err)
	}
	// Absence is a claim about the whole trace: it is read to its end, over the closed session, not as the prefix the follower had
	// received when the release returned.
	events := h.closeAndCollect("s1", func() {})
	if hasWritten(events, released.Holds[0].RequestId) {
		t.Fatalf("whatever the peer read, the backend claims no delivery: %v", summary(events))
	}
	assertNoDeliveryOnATerminatedConnection(t, events)
}

// Given a retained response whose peer reset, when it is released, then the outcome is PEER_CLOSED(RST) and nothing was attempted.
func TestAReleaseAfterThePeerResetIsPeerClosedRstAndNothingIsWritten(t *testing.T) {
	h, tl, rc, _, _ := retainedResponse(t, retainBoundMillis)
	rc.reset()
	tl.await("the reset is recorded when it is seen", isClosed)

	released := h.mustRelease("s1", "retain")

	d := released.Holds[0].Delivery
	if d == nil || d.Outcome != wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED ||
		d.PeerClose == nil || *d.PeerClose != wire.PeerCloseKind_PEER_CLOSE_KIND_RST || d.Attempt != wire.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED {
		t.Fatalf("a reset is never written to: %v", released)
	}
	// Absence is a claim about the whole trace: it is read to its end, over the closed session, not as the prefix the follower had
	// received when the release returned.
	events := h.closeAndCollect("s1", func() {})
	if hasWritten(events, released.Holds[0].RequestId) {
		t.Fatalf("no delivery after a reset: %v", summary(events))
	}
	assertNoDeliveryOnATerminatedConnection(t, events)
}

// Given a retained response whose socket the broker itself closed (a mutation closes the broker's connections), when it is released,
// then the write fails and the outcome is WRITE_FAILED, not PEER_CLOSED: no close of the peer was ever observed.
func TestAWriteThatFailsOnASocketTheBrokerClosedIsWriteFailedAndNotAPeerClose(t *testing.T) {
	h, tl, _, _, _ := retainedResponse(t, retainBoundMillis)
	if err := h.closeBrokerConnections(0); err != nil {
		t.Fatal(err)
	}
	tl.await("the connection is closed", isClosed)

	released := h.mustRelease("s1", "retain")

	d := released.Holds[0].Delivery
	if released.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED || d == nil ||
		d.Outcome != wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED ||
		d.Attempt != wire.WriteAttempt_WRITE_ATTEMPT_FAILED || d.PeerClose != nil || d.ErrorClass == nil || *d.ErrorClass == "" {
		t.Fatalf("the transport's own socket was closed, so the write failed and says how: %v", released)
	}
	// Absence is a claim about the whole trace: it is read to its end, over the closed session, not as the prefix the follower had
	// received when the release returned.
	events := h.closeAndCollect("s1", func() {})
	if hasWritten(events, released.Holds[0].RequestId) {
		t.Fatalf("a failed write is not a ResponseWritten: %v", summary(events))
	}
	assertNoDeliveryOnATerminatedConnection(t, events)
}

// Closing the session with a retained response discards it, records the discard with the cause SESSION_CLOSED before the stream ends,
// and writes nothing.
func TestClosingTheSessionWithARetainedResponseDiscardsItAndWritesNothing(t *testing.T) {
	h, _, rc, _, _ := retainedResponse(t, retainBoundMillis)
	rc.closeGracefully()

	events := h.closeAndCollect("s1", func() {})

	var released *wire.ScenarioEvent
	for _, ev := range events {
		if isReleased(ev) {
			released = ev
		}
	}
	if released == nil || released.GetResponseReleased().State != wire.HoldState_HOLD_STATE_DISCARDED ||
		released.GetResponseReleased().Cause != wire.HoldCause_HOLD_CAUSE_SESSION_CLOSED || released.GetResponseReleased().Delivery != nil {
		t.Fatalf("the close discards and records it, with no delivery: %v", summary(events))
	}
	if hasWritten(events, released.GetResponseReleased().RequestId) {
		t.Fatalf("nothing was written: %v", summary(events))
	}
	assertNoDeliveryOnATerminatedConnection(t, events)
}

// The retention bound is the longest a response is retained: past it the response is dropped (RETENTION_EXPIRED, a discard), a later
// release returns the same discard, and nothing is written. The peer's close alone resolved nothing in the meantime.
func TestTheRetentionBoundDiscardsTheResponseAndALaterReleaseReturnsTheSameDiscard(t *testing.T) {
	h, tl, rc, _, _ := retainedResponse(t, 600)
	rc.closeGracefully()
	tl.await("the peer's close", isClosed)
	h.delivered(tl, "s1")
	if n := count(tl.snapshot(), isReleased); n != 0 {
		t.Fatalf("a peer close alone resolves nothing: %v", summary(tl.snapshot()))
	}

	ev := tl.await("the bound passes", isReleased)

	r := ev.GetResponseReleased()
	if r.State != wire.HoldState_HOLD_STATE_DISCARDED || r.Cause != wire.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED || r.Delivery != nil {
		t.Fatalf("the bound expired: %v", r)
	}
	late := h.mustRelease("s1", "retain")
	if len(late.Holds) != 1 || late.Holds[0].State != wire.HoldState_HOLD_STATE_DISCARDED ||
		late.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED || late.Holds[0].Delivery != nil {
		t.Fatalf("a release after the bound returns the discard: %v", late)
	}
	// Absence is a claim about the whole trace: it is read to its end, over the closed session, not as the prefix the follower had
	// received when the release returned.
	events := h.closeAndCollect("s1", func() {})
	if hasWritten(events, r.RequestId) || count(events, isReleased) != 1 {
		t.Fatalf("one resolution and nothing written: %v", summary(events))
	}
}

// The default policy is unchanged, here as the negative control of the same stimulus: without the retention a peer close resolves the
// hold at once, discarded for the lost connection, and a later release attempts no write and claims no delivery.
func TestWithoutRetentionAPeerCloseStillDiscardsTheResponseAndRecordsNoDelivery(t *testing.T) {
	h, tl, rc, _ := heldResponse(t)
	rc.closeGracefully()

	r := tl.await("the drop", isReleased).GetResponseReleased()

	if r.State != wire.HoldState_HOLD_STATE_DISCARDED || r.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST || r.Delivery != nil {
		t.Fatalf("the default of section 3a: %v", r)
	}
	late := h.mustRelease("s1", "withhold")
	if late.Holds[0].State != wire.HoldState_HOLD_STATE_DISCARDED || late.Holds[0].Delivery != nil {
		t.Fatalf("a release after the loss claims no delivery: %v", late)
	}
}

// A retention that was not requested can never be had by accident: a release of an ordinary withheld response carries no delivery.
func TestAReleaseOfAnOrdinaryWithheldResponseCarriesNoDelivery(t *testing.T) {
	h, tl, rc, _ := heldResponse(t)

	released := h.mustRelease("s1", "withhold")

	if released.Holds[0].Delivery != nil {
		t.Fatalf("no retention, no delivery: %v", released)
	}
	if _, err := rc.response(holdSettle); err != nil {
		t.Fatal(err)
	}
	if r := tl.await("the release", isReleased).GetResponseReleased(); r.Delivery != nil {
		t.Fatalf("no retention, no delivery: %v", r)
	}
}

// Arming is refused, with the exact reason, for every rule the policy cannot honour: no bound or a bound out of range, a release bound
// beside it, a snapshot replacement beside it, retention on an API that does not advertise it (naming the id), and one more rule than
// the session retains.
func TestArmingARetentionTheBackendCannotHonourIsRefusedNamingWhy(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	arm := func(rule *wire.FaultRule) (error, *wire.ControlError) {
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
		if err == nil {
			return nil, nil
		}
		if values := trailer.Get("kestrel-error-bin"); len(values) == 1 {
			return err, typed(t, err, trailer)
		}
		return err, nil
	}
	for name, millis := range map[string]uint32{"zero": 0, "past the stall bound": 60001} {
		if err, _ := arm(produceRule("bad-"+strings.ReplaceAll(name, " ", "-"), wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(millis))); status.Code(err) != codes.InvalidArgument {
			t.Errorf("a retention bound %s is invalid, never clamped: %v", name, err)
		}
	}
	both := withholdResponseAction()
	released := uint32(500)
	both.GetWithholdResponse().ReleaseAfterMillis = &released
	both.GetWithholdResponse().RetainOnPeerCloseMillis = &released
	if err, _ := arm(produceRule("both", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, both)); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a retained response has no release bound: %v", err)
	}
	snapshot := "s"
	replaced := retainAction(500)
	replaced.GetWithholdResponse().ReplaceWithSnapshot = &snapshot
	if err, _ := arm(produceRule("replaced", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, replaced)); status.Code(err) != codes.InvalidArgument {
		t.Errorf("a retained response is not replaced by a snapshot: %v", err)
	}
	fetch := produceRule("fetch", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(500))
	fetch.Selector.ApiKey, fetch.Selector.Topic, fetch.Selector.Partition = int32(kmsg.Fetch), nil, nil
	fetch.Selector.OccurrenceScope = wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER
	err, detail := arm(fetch)
	if err == nil || detail == nil || detail.Kind != wire.ControlError_KIND_CAPABILITY_MISSING ||
		len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != "fault.before-send.withhold.api-1.survive-peer-close" {
		t.Errorf("an API without the cell is refused naming its id: %v %v", err, detail)
	}
	for i := 0; i < 64; i++ {
		if err, _ := arm(produceRule(fmt.Sprintf("r%d", i), wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(500))); err != nil {
			t.Fatalf("retention %d is within the limit: %v", i+1, err)
		}
	}
	err, _ = arm(produceRule("r64", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(500)))
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "at most 64 responses are retained per session") {
		t.Errorf("the 65th retention is refused naming the limit: %v", err)
	}
	if _, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "r0"}); err != nil {
		t.Fatal(err)
	}
	if err, _ := arm(produceRule("again", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(500))); err != nil {
		t.Errorf("a disarmed rule frees its place: %v", err)
	}
}

// Every release races a close of the peer, a thousand times over: whatever wins, the hold has exactly one resolution, the delivery
// agrees with the trace (WRITTEN only if its ResponseWritten precedes the close recorded for the connection, PEER_CLOSED never has a
// ResponseWritten), and no ResponseWritten follows a close of its connection.
func TestAReleaseRacedAgainstAPeerCloseHasOneResolutionAndNeverClaimsADeliveryAfterTheClose(t *testing.T) {
	rounds := 1000
	if testing.Short() {
		rounds = 100
	}
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	tl := h.follow("s1")
	var written, peerClosed int
	for i := 0; i < rounds; i++ {
		rule := fmt.Sprintf("retain-%d", i)
		sel := produceRule(rule, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, retainAction(retainBoundMillis))
		h.arm("s1", sel)
		rc := dialRaw(t, started.BootstrapAddresses[0])
		rc.send(rawProduceFrame(int32(i+1), "race"))
		tl.await(fmt.Sprintf("round %d is withheld", i), func(ev *wire.ScenarioEvent) bool {
			return ev.GetResponseWithheld() != nil && ev.GetResponseWithheld().RuleId == rule
		})

		var wg sync.WaitGroup
		var res *wire.ReleaseHoldResponse
		var err error
		wg.Add(2)
		go func() { defer wg.Done(); res, err = h.release("s1", rule) }()
		go func() { defer wg.Done(); rc.closeGracefully() }()
		wg.Wait()
		if err != nil || len(res.Holds) != 1 || res.Holds[0].Delivery == nil {
			t.Fatalf("round %d: one hold, released with a delivery: %v %v", i, res, err)
		}
		switch d := res.Holds[0].Delivery; d.Outcome {
		case wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN:
			written++
		case wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED:
			peerClosed++
		}
	}
	// The trace of every round is complete once the session is closed.
	events := h.closeAndCollect("s1", func() {})
	assertNoDeliveryOnATerminatedConnection(t, events)
	released := map[string]*wire.ScenarioEvent_ResponseReleased{}
	for _, ev := range events {
		if r := ev.GetResponseReleased(); r != nil {
			if released[r.HoldId] != nil {
				t.Fatalf("hold %s was resolved twice", r.HoldId)
			}
			released[r.HoldId] = r
		}
	}
	if len(released) != rounds {
		t.Fatalf("%d holds, %d resolutions", rounds, len(released))
	}
	for _, r := range released {
		w := hasWritten(events, r.RequestId)
		switch r.Delivery.Outcome {
		case wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN:
			if !w {
				t.Fatalf("WRITTEN without a ResponseWritten: %v", r)
			}
		case wire.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED:
			if w {
				t.Fatalf("PEER_CLOSED with a ResponseWritten: %v", r)
			}
		}
	}
	t.Logf("%d rounds: %d WRITTEN, %d PEER_CLOSED", rounds, written, peerClosed)
}
