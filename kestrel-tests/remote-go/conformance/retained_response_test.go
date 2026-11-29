// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C206 to C208 (#56): the retention of a withheld response across the peer's close (ORKA G07, ADR-0015 amendment) over
// the remote protocol, against the real host and the real kfake sidecar. A raw TCP peer sends one Metadata request and decides how
// its end ends (closed in order, half closed, reset); the delivery of the release and the finished complete trace are what is read.

func metadataSelector() *remotev1.FaultSelector {
	api := int32(3)
	return &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}
}

func retainingWithhold(rule string, retainMillis, releaseAfterMillis *uint32, snapshot *string) *remotev1.FaultRuleSpec {
	return &remotev1.FaultRuleSpec{
		RuleId: rule, Selector: metadataSelector(), Phase: phaseBeforeSend,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_WithholdResponse{WithholdResponse: &remotev1.WithholdResponseAction{
			RetainOnPeerCloseMillis: retainMillis, ReleaseAfterMillis: releaseAfterMillis, ReplaceWithSnapshot: snapshot}}},
	}
}

func millis(v uint32) *uint32 { return &v }

// metadataFrame is one Metadata request (version 5) written by hand.
func metadataFrame(corr int32) []byte {
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff)
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

type retentionPeer struct {
	conn *net.TCPConn
}

func dialRetentionPeer(t *testing.T, addr string) *retentionPeer {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p := &retentionPeer{conn: c.(*net.TCPConn)}
	t.Cleanup(func() { _ = p.conn.Close() })
	if _, err := p.conn.Write(metadataFrame(7)); err != nil {
		t.Fatal(err)
	}
	return p
}

// answered reports whether a whole answer arrives within the wait.
func (p *retentionPeer) answered(wait time.Duration) bool {
	_ = p.conn.SetReadDeadline(time.Now().Add(wait))
	head := make([]byte, 4)
	if _, err := io.ReadFull(p.conn, head); err != nil {
		return false
	}
	_, err := io.ReadFull(p.conn, make([]byte, binary.BigEndian.Uint32(head)))
	return err == nil
}

func (p *retentionPeer) reset() {
	_ = p.conn.SetLinger(0)
	_ = p.conn.Close()
}

// retained opens a session, arms a retaining withhold on Metadata, sends the request from a raw peer and waits until the response is
// withheld.
func (f *fixture) retained(t *testing.T, key string, bound uint32) (string, *retentionPeer, *remotev1.ObservedEvent) {
	t.Helper()
	opened := f.create(t, key)
	id := opened.GetSessionId()
	f.arm(t, id, "a1", retainingWithhold("w1", millis(bound), nil, nil))
	peer := dialRetentionPeer(t, opened.GetBootstrapServers()[0])
	fired := f.waitFault(t, id, "w1", waitFired, 20000)
	if fired.GetFired().GetFaultApplied().GetActionKind() != "withhold-response" {
		t.Fatalf("the response is withheld: %v", fired)
	}
	return id, peer, fired.GetFired()
}

func (f *fixture) awaitClose(t *testing.T, id string) {
	t.Helper()
	got, err := f.clients.events.Await(as(f.sess), &remotev1.AwaitRequest{
		SessionId: id, FromStart: true, TimeoutMillis: 20000,
		Match: &remotev1.EventMatch{Type: remotev1.EventType_EVENT_TYPE_CONNECTION_CLOSED}})
	if err != nil || !isMatch(got) {
		var seen []string
		if op, ferr := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "diagnose"}); ferr == nil {
			for _, e := range eventsOf(t, op) {
				seen = append(seen, e.GetType())
			}
		}
		t.Fatalf("the close of the peer is recorded when the backend sees it: %v %v (trace: %v)", got, err, seen)
	}
}

type deliveryReading int

const (
	deliveryUnrecognised deliveryReading = iota
	deliveryNotRetained
	deliveryWritten
	deliveryWriteFailed
	deliveryPeerClosed
)

// readDelivery: tier 2. Only an outcome this reader knows, whose attempt and peer close agree with it, is a reading; anything else is
// unrecognised and never a write the backend claims.
func readDelivery(present bool, d *remotev1.ResponseDelivery) deliveryReading {
	if !present {
		return deliveryNotRetained
	}
	attempt := d.GetAttempt()
	switch attempt {
	case remotev1.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED, remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED, remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED:
	default:
		return deliveryUnrecognised
	}
	failed := attempt == remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED
	switch d.GetOutcome() {
	case remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN:
		if d.PeerClose == nil && attempt == remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED && d.ErrorClass == nil {
			return deliveryWritten
		}
	case remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED:
		if d.PeerClose == nil && attempt != remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED && d.GetErrorClass() != "" {
			return deliveryWriteFailed
		}
	case remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED:
		switch d.GetPeerClose() {
		case remotev1.PeerCloseKind_PEER_CLOSE_KIND_FIN, remotev1.PeerCloseKind_PEER_CLOSE_KIND_RST, remotev1.PeerCloseKind_PEER_CLOSE_KIND_READ_ERROR:
			if d.PeerClose != nil && failed == (d.ErrorClass != nil) {
				return deliveryPeerClosed
			}
		}
	}
	return deliveryUnrecognised
}

func claimsWrite(present bool, d *remotev1.ResponseDelivery) bool {
	return readDelivery(present, d) == deliveryWritten
}

// noDeliveryAfterAClose is the invariant every trace below must hold: no response is written after the close of its connection.
func noDeliveryAfterAClose(t *testing.T, events []*remotev1.ObservedEvent) {
	t.Helper()
	conn := map[string]string{}
	closedAt := map[string]int64{}
	for _, e := range events {
		if o := e.GetRequestObserved(); o != nil {
			conn[o.GetRequestId()] = o.GetConnectionId()
		}
		if c := e.GetConnectionClosed(); c != nil && c.ConnectionId != nil {
			closedAt[c.GetConnectionId()] = e.GetSequence()
		}
	}
	for _, e := range events {
		if w := e.GetResponseWritten(); w != nil {
			if at, ok := closedAt[conn[w.GetRequestId()]]; ok && e.GetSequence() > at {
				t.Fatalf("a response was written after the close of its connection: #%d after #%d", e.GetSequence(), at)
			}
		}
	}
}

func hasResponseWritten(events []*remotev1.ObservedEvent, request string) bool {
	return len(eventsWhere(events, func(e *remotev1.ObservedEvent) bool { return e.GetResponseWritten().GetRequestId() == request })) > 0
}

func TestC206_aResponseIsRetainedAcrossThePeersCloseOnlyWithABoundInRangeAndNoReleaseBoundOrReplacementAndOnlyWhereTheSessionAdvertisesItNamingTheCell(t *testing.T) {
	f := newFixture(t)
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !contains(caps.GetSupportedFeatures(), "fault.hold.retain.v1") {
		t.Fatalf("a host with holds advertises the retention: %v", caps.GetSupportedFeatures())
	}
	id := f.create(t, "k1").GetSessionId()

	held := f.arm(t, id, "a1", retainingWithhold("w1", millis(5000), nil, nil))
	f.arm(t, id, "a2", retainingWithhold("w2", millis(60000), nil, nil)) // the longest bound
	f.arm(t, id, "a3", retainingWithhold("w3", nil, nil, nil))           // not set: the default policy
	retry, err := f.armRaw(id, "a1", retainingWithhold("w1", millis(5000), nil, nil))
	if err != nil || retry.GetArmFault().GetRuleId() != "w1" || retry.GetState() != held.GetState() {
		t.Fatalf("a retried arm returns the record: %v %v", retry, err)
	}
	_, err = f.armRaw(id, "a1", retainingWithhold("w1", millis(6000), nil, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)

	snapshot := "s"
	for name, rule := range map[string]*remotev1.FaultRuleSpec{
		"zero":                 retainingWithhold("b0", millis(0), nil, nil),
		"past the stall bound": retainingWithhold("b1", millis(60001), nil, nil),
		"with a release bound": retainingWithhold("b2", millis(5000), millis(1000), nil),
		"with a replacement":   retainingWithhold("b3", millis(5000), nil, &snapshot),
	} {
		_, err := f.armRaw(id, "k-"+rule.GetRuleId(), rule)
		if err == nil || status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s is refused invalid-argument, never clamped: %v", name, err)
		}
		f.assertNoRecord(t, id, "k-"+rule.GetRuleId())
	}

	// A Fetch withhold cannot be retained by this session: refused unsupported naming the exact id, and nothing is armed.
	fetch := int32(1)
	rule := retainingWithhold("u1", millis(5000), nil, nil)
	rule.Selector = &remotev1.FaultSelector{ApiKey: &fetch, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER}
	_, err = f.armRaw(id, "k-u1", rule)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.withhold.api-1.survive-peer-close") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "k-u1")
}

func TestC207_aReleaseOfARetainedResponseReportsWhatBecameOfItsWriteAndNothingIsClaimedAfterThePeerClosedOrWhenTheBoundDroppedIt(t *testing.T) {
	f := newFixture(t)
	bound := uint32(60000)

	// Released before any close: written, the peer reads the answer, the release is recorded before the response it released.
	id, peer, _ := f.retained(t, "written", bound)
	if peer.answered(300 * time.Millisecond) {
		t.Fatal("the peer sees nothing of a retained response")
	}
	released := f.release(t, id, "x1", "w1")
	again := f.release(t, id, "x2", "w1")
	hold := released.GetReleaseHold().GetHolds()[0]
	if hold.GetState() != remotev1.HoldState_HOLD_STATE_RELEASED || readDelivery(hold.Delivery != nil, hold.GetDelivery()) != deliveryWritten {
		t.Fatalf("no close was observed and the socket accepted every byte: %v", hold)
	}
	if !peer.answered(20 * time.Second) {
		t.Fatal("the peer reads the answer")
	}
	if again.GetReleaseHold().GetHolds()[0].String() != hold.String() {
		t.Fatalf("a repeated release returns the established outcome with its delivery: %v %v", hold, again)
	}
	events := eventsOf(t, f.finish(t, id, "f"))
	released1 := eventsWhere(events, func(e *remotev1.ObservedEvent) bool { return e.GetResponseReleased() != nil })
	if len(released1) != 1 || released1[0].GetResponseReleased().GetDelivery().String() != hold.GetDelivery().String() ||
		!hasResponseWritten(events, hold.GetRequestId()) {
		t.Fatalf("the event says what the release answer says and the response was written: %v", released1)
	}
	written := eventsWhere(events, func(e *remotev1.ObservedEvent) bool {
		return e.GetResponseWritten().GetRequestId() == hold.GetRequestId()
	})
	if released1[0].GetSequence() >= written[0].GetSequence() {
		t.Fatal("the release is recorded before the response it released")
	}
	noDeliveryAfterAClose(t, events)

	// The peer closes in order, half closes, resets: nothing is resolved by the close, and a release claims no delivery after it.
	for _, tc := range []struct {
		name  string
		end   func(*retentionPeer)
		close remotev1.PeerCloseKind
		fault func(*testing.T, *fixture, string)
	}{
		{"a close in order", func(p *retentionPeer) { _ = p.conn.Close() }, remotev1.PeerCloseKind_PEER_CLOSE_KIND_FIN, nil},
		{"a half close", func(p *retentionPeer) { _ = p.conn.CloseWrite() }, remotev1.PeerCloseKind_PEER_CLOSE_KIND_FIN, nil},
		{"a reset", func(p *retentionPeer) { p.reset() }, remotev1.PeerCloseKind_PEER_CLOSE_KIND_RST, nil},
	} {
		id, peer, _ := f.retained(t, tc.name, bound)
		tc.end(peer)
		f.awaitClose(t, id)
		if w := f.waitFault(t, id, "w1", waitResolved, 300); w.GetTimedOut() == nil {
			t.Fatalf("%s: the close of the peer resolves nothing: %v", tc.name, w)
		}

		hold := f.release(t, id, "x1", "w1").GetReleaseHold().GetHolds()[0]

		d := hold.GetDelivery()
		if hold.GetState() != remotev1.HoldState_HOLD_STATE_RELEASED || readDelivery(hold.Delivery != nil, d) != deliveryPeerClosed ||
			d.GetPeerClose() != tc.close {
			t.Fatalf("%s: the peer had closed before the write began: %v", tc.name, hold)
		}
		if (tc.close == remotev1.PeerCloseKind_PEER_CLOSE_KIND_RST) != (d.GetAttempt() == remotev1.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED) {
			t.Fatalf("%s: a reset is never written to, an end of stream is attempted: %v", tc.name, d)
		}
		if claimsWrite(true, d) {
			t.Fatalf("%s: nothing is claimed after a close", tc.name)
		}
		if tc.name == "a half close" {
			if !peer.answered(20 * time.Second) {
				t.Logf("a half-closed peer may read what was written to it; this one did not")
			}
		}
		events := eventsOf(t, f.finish(t, id, "f"))
		if hasResponseWritten(events, hold.GetRequestId()) {
			t.Fatalf("%s: no delivery is claimed on a terminated connection: no ResponseWritten", tc.name)
		}
		noDeliveryAfterAClose(t, events)
	}

	// The backend's own socket fails (the broker closes the connections it admitted): write-failed, never a peer close.
	id, _, _ = f.retained(t, "failing", bound)
	f.mutate(t, id, "m1", closeConnections(0))
	hold = f.release(t, id, "x1", "w1").GetReleaseHold().GetHolds()[0]
	if d := hold.GetDelivery(); readDelivery(hold.Delivery != nil, d) != deliveryWriteFailed || d.PeerClose != nil ||
		d.GetAttempt() != remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED {
		t.Fatalf("no close of the peer was ever observed: %v", hold)
	}
	noDeliveryAfterAClose(t, eventsOf(t, f.finish(t, id, "f")))

	// The bound drops the response: a discard with no delivery, and a later release returns the same.
	id, peer, _ = f.retained(t, "bounded", 600)
	_ = peer.conn.Close()
	f.awaitClose(t, id)
	dropped := f.waitFault(t, id, "w1", waitResolved, 20000).GetFired().GetResponseReleased()
	if dropped.GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED || dropped.GetCause() != remotev1.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED ||
		dropped.Delivery != nil {
		t.Fatalf("the bound expired: %v", dropped)
	}
	late := f.release(t, id, "x1", "w1").GetReleaseHold().GetHolds()[0]
	if late.GetCause() != remotev1.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED || late.Delivery != nil {
		t.Fatalf("a release after the bound returns the same discard: %v", late)
	}

	// Without the policy a close of the peer discards, as ever, and the release claims no delivery.
	opened := f.create(t, "plain")
	plain := f.arm(t, opened.GetSessionId(), "a1", retainingWithhold("w1", nil, nil, nil))
	if plain.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the default withhold arms: %v", plain)
	}
	dial := dialRetentionPeer(t, opened.GetBootstrapServers()[0])
	f.waitFault(t, opened.GetSessionId(), "w1", waitFired, 20000)
	_ = dial.conn.Close()
	lost := f.waitFault(t, opened.GetSessionId(), "w1", waitResolved, 20000).GetFired().GetResponseReleased()
	if lost.GetState() != remotev1.HoldState_HOLD_STATE_DISCARDED || lost.GetCause() != remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST || lost.Delivery != nil {
		t.Fatalf("the default of section 3a: %v", lost)
	}
}

func TestC208_aReaderNeverTakesAnUnsetOrUnknownDeliveryOrOneThatContradictsItselfOrAnAttemptAfterACloseAsAWriteTheBackendClaims(t *testing.T) {
	ptr := func(k remotev1.PeerCloseKind) *remotev1.PeerCloseKind { return &k }
	text := func(s string) *string { return &s }
	written := &remotev1.ResponseDelivery{Outcome: remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITTEN, Attempt: remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED}
	failed := &remotev1.ResponseDelivery{Outcome: remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_WRITE_FAILED,
		Attempt: remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED, ErrorClass: text("reset")}
	fin := &remotev1.ResponseDelivery{Outcome: remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
		PeerClose: ptr(remotev1.PeerCloseKind_PEER_CLOSE_KIND_FIN), Attempt: remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED}
	rst := &remotev1.ResponseDelivery{Outcome: remotev1.ResponseDeliveryOutcome_RESPONSE_DELIVERY_OUTCOME_PEER_CLOSED,
		PeerClose: ptr(remotev1.PeerCloseKind_PEER_CLOSE_KIND_RST), Attempt: remotev1.WriteAttempt_WRITE_ATTEMPT_NOT_ATTEMPTED}
	clone := func(d *remotev1.ResponseDelivery, edit func(*remotev1.ResponseDelivery)) *remotev1.ResponseDelivery {
		c := proto.Clone(d).(*remotev1.ResponseDelivery)
		edit(c)
		return c
	}
	for name, tc := range map[string]struct {
		d    *remotev1.ResponseDelivery
		want deliveryReading
	}{
		"written":         {written, deliveryWritten},
		"write failed":    {failed, deliveryWriteFailed},
		"a FIN, accepted": {fin, deliveryPeerClosed},
		"a reset":         {rst, deliveryPeerClosed},
		"a FIN, failed": {clone(fin, func(d *remotev1.ResponseDelivery) {
			d.Attempt = remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED
			d.ErrorClass = text("closed")
		}), deliveryPeerClosed},
		"unset":                     {&remotev1.ResponseDelivery{}, deliveryUnrecognised},
		"unknown outcome":           {clone(written, func(d *remotev1.ResponseDelivery) { d.Outcome = 77 }), deliveryUnrecognised},
		"unknown attempt":           {clone(written, func(d *remotev1.ResponseDelivery) { d.Attempt = 77 }), deliveryUnrecognised},
		"written, attempt failed":   {clone(written, func(d *remotev1.ResponseDelivery) { d.Attempt = remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED }), deliveryUnrecognised},
		"written with a close":      {clone(written, func(d *remotev1.ResponseDelivery) { d.PeerClose = ptr(remotev1.PeerCloseKind_PEER_CLOSE_KIND_FIN) }), deliveryUnrecognised},
		"written with a class":      {clone(written, func(d *remotev1.ResponseDelivery) { d.ErrorClass = text("closed") }), deliveryUnrecognised},
		"failed without a class":    {clone(failed, func(d *remotev1.ResponseDelivery) { d.ErrorClass = nil }), deliveryUnrecognised},
		"failed, accepted":          {clone(failed, func(d *remotev1.ResponseDelivery) { d.Attempt = remotev1.WriteAttempt_WRITE_ATTEMPT_ACCEPTED }), deliveryUnrecognised},
		"failed with a close":       {clone(failed, func(d *remotev1.ResponseDelivery) { d.PeerClose = ptr(remotev1.PeerCloseKind_PEER_CLOSE_KIND_RST) }), deliveryUnrecognised},
		"a close of no kind":        {clone(fin, func(d *remotev1.ResponseDelivery) { d.PeerClose = nil }), deliveryUnrecognised},
		"a close of unknown kind":   {clone(fin, func(d *remotev1.ResponseDelivery) { d.PeerClose = ptr(77) }), deliveryUnrecognised},
		"a close with a class":      {clone(fin, func(d *remotev1.ResponseDelivery) { d.ErrorClass = text("closed") }), deliveryUnrecognised},
		"a close, failed, no class": {clone(fin, func(d *remotev1.ResponseDelivery) { d.Attempt = remotev1.WriteAttempt_WRITE_ATTEMPT_FAILED }), deliveryUnrecognised},
	} {
		if got := readDelivery(true, tc.d); got != tc.want {
			t.Errorf("%s: read as %v, want %v", name, got, tc.want)
		}
		if claimsWrite(true, tc.d) != (tc.want == deliveryWritten) {
			t.Errorf("%s: only a consistent written outcome is a write the backend claims", name)
		}
	}
	if readDelivery(false, nil) != deliveryNotRetained {
		t.Error("absent is not retained, never written")
	}
	if readHold(remotev1.HoldState_HOLD_STATE_DISCARDED, remotev1.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED) != holdDiscarded ||
		readHold(remotev1.HoldState_HOLD_STATE_RELEASED, remotev1.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED) != holdUnrecognised {
		t.Error("an expired retention is a discard whose cause this reader knows, and never a release")
	}
}
