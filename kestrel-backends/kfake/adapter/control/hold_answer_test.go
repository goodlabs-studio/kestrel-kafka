// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"io"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A request held with an answer is, when released, answered with the error and never processed (ORKA HoldFaultedResponse, Z-11).

func holdAnsweringAction(code int32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_HoldRequest_{HoldRequest: &wire.RuleAction_HoldRequest{AnswerOnReleaseErrorCode: &code}}}
}

// produceCode reads the response frame of a raw Produce (version 7) and returns the error code of t-0 and its base offset, as encoded.
func (r *rawClient) produceCode(limit time.Duration) (int16, int64) {
	r.t.Helper()
	_ = r.conn.SetReadDeadline(time.Now().Add(limit))
	head := make([]byte, 4)
	if _, err := io.ReadFull(r.conn, head); err != nil {
		r.t.Fatalf("response: %v", err)
	}
	body := make([]byte, binary.BigEndian.Uint32(head))
	if _, err := io.ReadFull(r.conn, body); err != nil {
		r.t.Fatalf("response: %v", err)
	}
	resp := kmsg.NewPtrProduceResponse()
	resp.SetVersion(7)
	if err := resp.ReadFrom(body[4:]); err != nil { // past the correlation id
		r.t.Fatalf("the response does not decode: %v", err)
	}
	p := resp.Topics[0].Partitions[0]
	return p.ErrorCode, p.BaseOffset
}

// Given a hold that answers with NOT_LEADER_OR_FOLLOWER on release, when a Produce is held, another client's Produce is applied while it
// is held, and the hold is released, then the held client is answered with exactly code 6 (read as encoded, base offset -1), its record was
// never applied (the end offset stays at the other client's one record), the trace records one resolution (released) and the response
// attributed to the hold's FaultApplied, and the next Produce is the cluster's own.
func TestAHeldProduceThatIsToBeAnsweredWithAnErrorIsNeverProcessedAndIsAnsweredWithItOnRelease(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdAnsweringAction(6)))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "stale-victim"))
	applied := tl.await("the hold is established", isApplied)
	if applied.GetFaultApplied().ActionKind != "hold-request" {
		t.Fatalf("the hold is recorded as a hold-request: %v", applied)
	}

	other := dialRaw(t, started.BootstrapAddresses[0])
	other.send(rawProduceFrame(1, "other"))
	if code, base := other.produceCode(holdSettle); code != 0 || base != 0 {
		t.Fatalf("another client's Produce is applied while one is held: %d at %d", code, base)
	}
	awaitHighWatermark(t, started.BootstrapAddresses, 1, "the other client's record")

	h.mustRelease("s1", "hold")

	if code, base := rc.produceCode(holdSettle); code != 6 || base != -1 {
		t.Fatalf("the held client is answered with NOT_LEADER_OR_FOLLOWER and no offset: %d at %d", code, base)
	}
	if got := highWatermark(t, started.BootstrapAddresses); got != 1 {
		t.Fatalf("the held record was never applied: the end offset is %d", got)
	}
	resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
	written := tl.await("the response", func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == resolved.RequestId
	})
	if resolved.State != wire.HoldState_HOLD_STATE_RELEASED {
		t.Fatalf("the hold is released: %v", resolved)
	}
	events := tl.snapshot()
	if n := count(events, isHoldResolved); n != 1 {
		t.Fatalf("exactly one resolution: %d: %v", n, summary(events))
	}
	if cause := causeOf(t, events, written); cause.EventId != applied.EventId {
		t.Fatalf("the answer is attributed to the hold's FaultApplied: %v", cause)
	}
	// The rule fired once: the next Produce is the cluster's own.
	rc.send(rawProduceFrame(2, "next"))
	if code, base := rc.produceCode(holdSettle); code != 0 || base != 1 {
		t.Fatalf("the next Produce is the cluster's own: %d at %d", code, base)
	}
}

// A hold that answers is refused where the backend cannot prove it: an error code without a cell, and a hold of an API whose answer is
// not proven.
func TestAHoldThatAnswersWithAnErrorIsRefusedWhereItCannotBeProven(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for name, rule := range map[string]*wire.FaultRule{
		"a code the API has no cell for": produceRule("a", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdAnsweringAction(4242)),
	} {
		if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err == nil {
			t.Errorf("%s: the rule must be refused", name)
		}
	}
	metadata := produceRule("m", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdAnsweringAction(6))
	metadata.Selector.ApiKey = int32(kmsg.Metadata)
	metadata.Selector.Topic, metadata.Selector.Partition = nil, nil
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: metadata}); err == nil {
		t.Error("a Metadata hold is not offered, so is its answer")
	}
}
