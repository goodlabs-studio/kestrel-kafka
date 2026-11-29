// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The reader row of the hold contract (C67, C2b): how a Go consumer reads a hold resolution and the outcome of a
// release, asserted on crafted messages so that an older or newer schema is represented without a second host.

type holdReading int

const (
	holdUnrecognised holdReading = iota
	holdReleased
	holdDiscarded
)

// readHold: tier 2. Only a state and a cause this reader knows, that agree (a release is requested, a discard is a lost
// connection or a closed session), are a reading. An unset or newer value and a mismatch are unrecognised, never a release.
func readHold(state remotev1.HoldState, cause remotev1.HoldCause) holdReading {
	switch cause {
	case remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED:
		if state == remotev1.HoldState_HOLD_STATE_RELEASED {
			return holdReleased
		}
	case remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST, remotev1.HoldCause_HOLD_CAUSE_SESSION_CLOSED, remotev1.HoldCause_HOLD_CAUSE_RETENTION_EXPIRED:
		if state == remotev1.HoldState_HOLD_STATE_DISCARDED {
			return holdDiscarded
		}
	}
	return holdUnrecognised
}

// readResolution is the resolution a hold event states, or unrecognised when it is not a well formed one.
func readResolution(e *remotev1.ObservedEvent) holdReading {
	if r := e.GetRequestHoldResolved(); r != nil {
		if r.GetHoldId() == "" || r.GetRequestId() == "" || r.GetConnectionId() == "" {
			return holdUnrecognised
		}
		return readHold(r.GetState(), r.GetCause())
	}
	if r := e.GetResponseReleased(); r != nil {
		if r.GetHoldId() == "" || r.GetRequestId() == "" {
			return holdUnrecognised
		}
		return readHold(r.GetState(), r.GetCause())
	}
	return holdUnrecognised
}

// readResolvedWait: a wait for a resolution is a fire only when the event it carries is a well formed resolution.
func readResolvedWait(r *remotev1.WaitFaultResponse) faultWaitReading {
	if _, fired := r.GetResult().(*remotev1.WaitFaultResponse_Fired); fired {
		if readResolution(r.GetFired()) == holdUnrecognised {
			return faultWaitUnrecognised
		}
		return faultWaitFired
	}
	return readFaultWait(r)
}

// isReleased: a release succeeded only when the operation is a plain success that carries outcomes and every outcome is a
// well formed release. A discard, an unknown outcome and an unknown effect are not.
func isReleased(op *remotev1.Operation) bool {
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetReleaseHold() == nil || len(op.GetReleaseHold().GetHolds()) == 0 {
		return false
	}
	for _, h := range op.GetReleaseHold().GetHolds() {
		if h.GetHoldId() == "" || readHold(h.GetState(), h.GetCause()) != holdReleased {
			return false
		}
	}
	return true
}

func TestC67_anUnsetOrUnknownHoldStateOrCauseAMismatchOfThemAndAResolutionWithNoConnectionAreNeverReadAsAReleaseOrAResolution(t *testing.T) {
	good := func() *remotev1.ObservedEvent_RequestHoldResolved {
		return &remotev1.ObservedEvent_RequestHoldResolved{
			HoldId: "hold-1", RuleId: "r1", RequestId: "req-1", ConnectionId: "conn-1",
			State: remotev1.HoldState_HOLD_STATE_RELEASED, Cause: remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED}
	}
	event := func(r *remotev1.ObservedEvent_RequestHoldResolved) *remotev1.ObservedEvent {
		return &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_RequestHoldResolved_{RequestHoldResolved: r}}
	}
	with := func(change func(*remotev1.ObservedEvent_RequestHoldResolved)) *remotev1.ObservedEvent {
		r := good()
		change(r)
		return event(r)
	}

	if readResolution(event(good())) != holdReleased {
		t.Fatalf("a well formed release is a release")
	}
	if readResolution(with(func(r *remotev1.ObservedEvent_RequestHoldResolved) {
		r.State, r.Cause = remotev1.HoldState_HOLD_STATE_DISCARDED, remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST
	})) != holdDiscarded {
		t.Fatalf("a well formed discard is a discard")
	}
	for name, change := range map[string]func(*remotev1.ObservedEvent_RequestHoldResolved){
		"an unset state": func(r *remotev1.ObservedEvent_RequestHoldResolved) {
			r.State = remotev1.HoldState_HOLD_STATE_UNSPECIFIED
		},
		"a state of a newer schema": func(r *remotev1.ObservedEvent_RequestHoldResolved) { r.State = remotev1.HoldState(77) },
		"an unset cause": func(r *remotev1.ObservedEvent_RequestHoldResolved) {
			r.Cause = remotev1.HoldCause_HOLD_CAUSE_UNSPECIFIED
		},
		"a cause of a newer schema": func(r *remotev1.ObservedEvent_RequestHoldResolved) { r.Cause = remotev1.HoldCause(77) },
		"a release naming a lost link": func(r *remotev1.ObservedEvent_RequestHoldResolved) {
			r.Cause = remotev1.HoldCause_HOLD_CAUSE_CONNECTION_LOST
		},
		"a discard naming a release":      func(r *remotev1.ObservedEvent_RequestHoldResolved) { r.State = remotev1.HoldState_HOLD_STATE_DISCARDED },
		"a resolution with no connection": func(r *remotev1.ObservedEvent_RequestHoldResolved) { r.ConnectionId = "" },
	} {
		if readResolution(with(change)) != holdUnrecognised {
			t.Fatalf("%s is never read as a release or a discard", name)
		}
	}
	if readResolution(&remotev1.ObservedEvent{}) != holdUnrecognised {
		t.Fatalf("an event that is not a resolution is not one")
	}
	response := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_ResponseReleased_{ResponseReleased: &remotev1.ObservedEvent_ResponseReleased{
		HoldId: "hold-2", RequestId: "req-2", State: remotev1.HoldState_HOLD_STATE_RELEASED, Cause: remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED}}}
	if readResolution(response) != holdReleased {
		t.Fatalf("a well formed response release is a release")
	}
	unset := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_ResponseReleased_{ResponseReleased: &remotev1.ObservedEvent_ResponseReleased{HoldId: "hold-2", RequestId: "req-2"}}}
	if readResolution(unset) != holdUnrecognised {
		t.Fatalf("a response release with no state is not a release")
	}

	// A resolved wait is a fire only when the event it carries is a well formed resolution.
	fired := func(e *remotev1.ObservedEvent) *remotev1.WaitFaultResponse {
		return &remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Fired{Fired: e}}
	}
	if readResolvedWait(fired(event(good()))) != faultWaitFired {
		t.Fatalf("a resolution is a fire of a resolved wait")
	}
	if readResolvedWait(fired(with(func(r *remotev1.ObservedEvent_RequestHoldResolved) { r.State = remotev1.HoldState(77) }))) != faultWaitUnrecognised {
		t.Fatalf("an unknown state is not a resolution")
	}
	applied := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_FaultApplied_{FaultApplied: &remotev1.ObservedEvent_FaultApplied{RuleId: "r1"}}}
	if readResolvedWait(fired(applied)) != faultWaitUnrecognised {
		t.Fatalf("the hold being applied is not its resolution")
	}
	if readResolvedWait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_TimedOut{TimedOut: &remotev1.FaultWaitTimedOut{}}}) != faultWaitTimedOut {
		t.Fatalf("a timeout is a timeout")
	}

	// A release is read as a release only when every outcome in it is one.
	released := &remotev1.HoldOutcome{HoldId: "hold-1", RequestId: "req-1",
		State: remotev1.HoldState_HOLD_STATE_RELEASED, Cause: remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED}
	discarded := &remotev1.HoldOutcome{HoldId: "hold-2", RequestId: "req-2",
		State: remotev1.HoldState_HOLD_STATE_DISCARDED, Cause: remotev1.HoldCause_HOLD_CAUSE_SESSION_CLOSED}
	unknown := &remotev1.HoldOutcome{HoldId: "hold-3", RequestId: "req-3", State: remotev1.HoldState(77), Cause: remotev1.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED}
	operation := func(state remotev1.OperationState, outcomes ...*remotev1.HoldOutcome) *remotev1.Operation {
		return &remotev1.Operation{State: state, Result: &remotev1.Operation_ReleaseHold{ReleaseHold: &remotev1.ReleaseHoldResult{RuleId: "r1", Holds: outcomes}}}
	}
	if !isReleased(operation(remotev1.OperationState_SUCCEEDED, released)) {
		t.Fatalf("a plain success of released holds is a release")
	}
	if isReleased(operation(remotev1.OperationState_SUCCEEDED, released, discarded)) || isReleased(operation(remotev1.OperationState_SUCCEEDED, unknown)) {
		t.Fatalf("a discard and an unknown outcome are never a release")
	}
	if isReleased(operation(remotev1.OperationState_SUCCEEDED)) || isReleased(&remotev1.Operation{State: remotev1.OperationState_SUCCEEDED}) {
		t.Fatalf("a release of nothing, and a success with no result, are not a release")
	}
	if isReleased(operation(remotev1.OperationState_UNRESOLVED, released)) || isReleased(operation(remotev1.OperationState(77), released)) {
		t.Fatalf("an unknown effect is never a release")
	}
}
