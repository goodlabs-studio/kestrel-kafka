// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Timed release (D2-09, D2-10; ADR-0015 section 3, "after a bound"). The tests with "OverRealTCP" in their name run on real
// sockets and the real clock, so they assert bounds with a tolerance for the clocks of two goroutines: they establish that the
// capability works over real TCP. The tests in hold_bound_virtual_test.go run the same control server and clusters in a synctest
// bubble, where the bound is asserted to the nanosecond.

const boundTolerance = 50 * time.Millisecond

func boundedHold(millis uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_HoldRequest_{HoldRequest: &wire.RuleAction_HoldRequest{ReleaseAfterMillis: &millis}}}
}

func boundedWithhold(millis uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_WithholdResponse_{WithholdResponse: &wire.RuleAction_WithholdResponse{ReleaseAfterMillis: &millis}}}
}

// A hold with a bound released by nobody ends by itself: the request is applied once, after the bound, the
// client is answered, and RequestHoldResolved says Released by BOUND_EXPIRED.
func TestATimedRequestHoldReleasesItselfAfterItsBoundOverRealTCP(t *testing.T) {
	const bound = 600 * time.Millisecond
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	sent := time.Now()
	rc.send(rawProduceFrame(1, "timed"))
	tl.await("the hold is established", isApplied)

	if got := highWatermark(t, started.BootstrapAddresses); got != 0 {
		t.Fatalf("a held request is not applied before its bound: end offset %d", got)
	}
	if _, err := rc.response(bound / 4); err == nil {
		t.Fatal("the client was answered before the bound")
	}
	corr, err := rc.response(holdSettle)
	elapsed := time.Since(sent)
	if err != nil || corr != 1 {
		t.Fatalf("the client is answered after the bound: %d %v", corr, err)
	}
	if elapsed < bound-boundTolerance {
		t.Fatalf("the client was answered after %v, before the bound %v", elapsed, bound)
	}
	awaitHighWatermark(t, started.BootstrapAddresses, 1, "the request is applied exactly once after its bound")

	resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
	if resolved.State != wire.HoldState_HOLD_STATE_RELEASED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
		t.Fatalf("a timed hold ends released by its bound: %v", resolved)
	}
	again := h.mustRelease("s1", "hold")
	if len(again.Holds) != 1 || again.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED ||
		again.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
		t.Fatalf("a release after the expiry returns the established outcome: %v", again)
	}
	if n := count(tl.snapshot(), isHoldResolved); n != 1 {
		t.Fatalf("exactly one resolution, got %d", n)
	}
}

// An explicit release before the bound wins, and the bound passing afterwards changes and records nothing.
func TestAnExplicitReleaseBeforeTheBoundWinsAndTheBoundThenDoesNothing(t *testing.T) {
	const bound = 200 * time.Millisecond
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "early"))
	tl.await("the hold is established", isApplied)

	resp := h.mustRelease("s1", "hold")
	if len(resp.Holds) != 1 || resp.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
		t.Fatalf("the release before the bound is the explicit one: %v", resp)
	}
	if corr, err := rc.response(holdSettle); err != nil || corr != 1 {
		t.Fatalf("answered: %d %v", corr, err)
	}
	// Real time on purpose: the bound is a real timer over real sockets, and its firing after a release leaves no event of its own to
	// wait for (an absence). The exact, event-concluded form of this claim is TestAnExplicitReleaseOneNanosecondBeforeTheBoundWinsAndTheBoundThenDoesNothing.
	time.Sleep(bound + 300*time.Millisecond)
	resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
	if resolved.Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
		t.Fatalf("the explicit release decided: %v", resolved)
	}
	if n := count(tl.snapshot(), isHoldResolved); n != 1 {
		t.Fatalf("the bound passing after a release records nothing more, got %d resolutions", n)
	}
	if got := highWatermark(t, started.BootstrapAddresses); got != 1 {
		t.Fatalf("applied once: %d", got)
	}
}

// A connection lost before the bound discards the request: the bound then releases nothing and the request is
// never applied.
func TestTheLossOfTheConnectionBeforeTheBoundDiscardsATimedHold(t *testing.T) {
	const bound = 200 * time.Millisecond
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(rawProduceFrame(1, "lost"))
	tl.await("the hold is established", isApplied)
	rc.reset()

	resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
	if resolved.State != wire.HoldState_HOLD_STATE_DISCARDED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
		t.Fatalf("the loss came first and discards: %v", resolved)
	}
	// Real time on purpose, as above; exact form: TestTheLossOfTheConnectionOneNanosecondBeforeTheBoundDiscardsATimedHold.
	time.Sleep(bound + 300*time.Millisecond)
	if n := count(tl.snapshot(), isHoldResolved); n != 1 {
		t.Fatalf("the bound passing after a discard records nothing more, got %d", n)
	}
	if got := highWatermark(t, started.BootstrapAddresses); got != 0 {
		t.Fatalf("a discarded request is never applied: %d", got)
	}
}

// A withheld response with a bound is a bounded latency: the effect is applied at once, the client sees nothing
// before the bound and gets the genuine response after it; ResponseReleased says released by the bound.
func TestATimedWithholdDelaysTheResponseByAtLeastItsBoundOverRealTCP(t *testing.T) {
	const bound = 600 * time.Millisecond
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", produceRule("withhold", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, boundedWithhold(uint32(bound.Milliseconds()))))
	tl := h.follow("s1")
	rc := dialRaw(t, started.BootstrapAddresses[0])
	sent := time.Now()
	rc.send(rawProduceFrame(1, "latency"))
	tl.await("the response is withheld", isWithheld)

	awaitHighWatermark(t, started.BootstrapAddresses, 1, "the effect is applied while the response is delayed")
	if _, err := rc.response(bound / 4); err == nil {
		t.Fatal("the response arrived before the bound")
	}
	corr, err := rc.response(holdSettle)
	elapsed := time.Since(sent)
	if err != nil || corr != 1 {
		t.Fatalf("the response arrives after the bound: %d %v", corr, err)
	}
	if elapsed < bound-boundTolerance {
		t.Fatalf("the response took %v, less than the bound %v", elapsed, bound)
	}
	released := tl.await("the release", isReleased).GetResponseReleased()
	if released.State != wire.HoldState_HOLD_STATE_RELEASED || released.Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
		t.Fatalf("the response is released by the bound: %v", released)
	}
	if got := highWatermark(t, started.BootstrapAddresses); got != 1 {
		t.Fatalf("the effect is applied once: %d", got)
	}
}

// What the backend cannot prove is refused with the exact missing id, and 0 or an over-long bound is not a bound.
func TestATimedHoldOnWhatIsNotProvenIsRefusedAndABadBoundIsInvalid(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	rule := produceRule("createpartitions", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(100))
	rule.Selector.ApiKey, rule.Selector.Topic, rule.Selector.Partition = 37, nil, nil
	rule.Selector.OccurrenceScope = wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER
	var trailer metadata.MD
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
	if err == nil {
		t.Fatal("a timed hold on CreatePartitions is armed, but nothing proves it")
	}
	detail := typed(t, err, trailer)
	if detail.Kind != wire.ControlError_KIND_CAPABILITY_MISSING || len(detail.MissingCapabilityIds) != 1 ||
		detail.MissingCapabilityIds[0] != "fault.before-apply.hold.api-37.bound" {
		t.Fatalf("want the single missing id fault.before-apply.hold.api-37.bound, got %v", detail)
	}
	for name, millis := range map[string]uint32{"zero": 0, "over ten minutes": 10*60*1000 + 1} {
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
			Rule: produceRule("bad-"+name, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(millis))})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("a bound of %s is invalid, never clamped or ignored: %v", name, err)
		}
	}
}
