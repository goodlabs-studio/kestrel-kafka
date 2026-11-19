package conformance

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The reader row of the fault contract (C54, B5, Proposed): how a Go consumer reads a wait result, a fault state and a
// disarm report, asserted on crafted messages so that an older or newer schema is represented without a second host.

func TestC54_anUnsetOrUnknownWaitResultAFiredResultWithNoFireAnUnknownFaultStateAndADisarmReportThatIsNotCleanAreNeverReadAsAFireAKnownStateOrACleanDisarm(t *testing.T) {
	matched := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_RuleMatched_{RuleMatched: &remotev1.ObservedEvent_RuleMatched{RuleId: "r1"}}}
	applied := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_FaultApplied_{FaultApplied: &remotev1.ObservedEvent_FaultApplied{RuleId: "r1"}}}
	armedOnly := &remotev1.ObservedEvent{Body: &remotev1.ObservedEvent_RuleArmed_{RuleArmed: &remotev1.ObservedEvent_RuleArmed{RuleId: "r1"}}}
	future := &remotev1.WaitFaultResponse{}
	future.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 30, protowire.BytesType), nil))
	wait := func(r *remotev1.WaitFaultResponse) faultWaitReading { return readFaultWait(r) }

	// A wait result: only a fired result that carries a fire is a fire.
	if wait(&remotev1.WaitFaultResponse{}) != faultWaitUnrecognised || wait(future) != faultWaitUnrecognised {
		t.Fatalf("an unset or newer wait result is never a fire")
	}
	if wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Fired{Fired: &remotev1.ObservedEvent{}}}) != faultWaitUnrecognised {
		t.Fatalf("a fired result whose event this reader cannot read is never a fire")
	}
	if wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Fired{Fired: armedOnly}}) != faultWaitUnrecognised {
		t.Fatalf("a RuleArmed is not a fire")
	}
	if wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Fired{Fired: matched}}) != faultWaitFired ||
		wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Fired{Fired: applied}}) != faultWaitFired {
		t.Fatalf("a match or an applied fault is a fire")
	}
	if wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_TimedOut{TimedOut: &remotev1.FaultWaitTimedOut{}}}) != faultWaitTimedOut ||
		wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Released{Released: &remotev1.FaultWaitReleased{}}}) != faultWaitReleased ||
		wait(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_ObservationFailed{ObservationFailed: &remotev1.FaultObservationFailed{}}}) != faultWaitObservationFailed {
		t.Fatalf("a timeout, a release and a failed observation are what they say")
	}
	if isFire(&remotev1.WaitFaultResponse{}) || isFire(&remotev1.WaitFaultResponse{Result: &remotev1.WaitFaultResponse_Released{Released: &remotev1.FaultWaitReleased{}}}) {
		t.Fatalf("only a fire is a fire")
	}

	// A state: only a state this reader knows is a reading.
	if readFaultState(&remotev1.FaultStatus{}) != faultStateUnrecognised || readFaultState(&remotev1.FaultStatus{State: remotev1.FaultState(77)}) != faultStateUnrecognised {
		t.Fatalf("an unspecified or unknown state is never read as a known one")
	}
	if readFaultState(&remotev1.FaultStatus{State: remotev1.FaultState_FAULT_STATE_ARMED}) != faultStateArmed ||
		readFaultState(&remotev1.FaultStatus{State: remotev1.FaultState_FAULT_STATE_DISARMED}) != faultStateDisarmed {
		t.Fatalf("a known state is read as itself")
	}

	// A disarm report: only a plain success with no residual is a clean disarm.
	clean := &remotev1.DisarmAllFaultsResult{Disarmed: []string{"r1"}}
	residual := &remotev1.DisarmAllFaultsResult{Disarmed: []string{"r1"}, Residual: []*remotev1.ResidualFault{{RuleId: "r2", Reason: "the backend could not be reached"}}}
	succeeded := func(r *remotev1.DisarmAllFaultsResult) *remotev1.Operation {
		return &remotev1.Operation{State: remotev1.OperationState_SUCCEEDED, Result: &remotev1.Operation_DisarmAllFaults{DisarmAllFaults: r}}
	}
	if !isCleanDisarm(succeeded(clean)) {
		t.Fatalf("a success with no residual is clean")
	}
	if isCleanDisarm(succeeded(residual)) {
		t.Fatalf("a residual is never a clean disarm, whatever the operation state says")
	}
	if isCleanDisarm(&remotev1.Operation{State: remotev1.OperationState_SUCCEEDED}) {
		t.Fatalf("a success with no report is not a clean disarm")
	}
	if isCleanDisarm(&remotev1.Operation{State: remotev1.OperationState_UNRESOLVED, Result: &remotev1.Operation_DisarmAllFaults{DisarmAllFaults: clean}}) ||
		isCleanDisarm(&remotev1.Operation{State: remotev1.OperationState(77), Result: &remotev1.Operation_DisarmAllFaults{DisarmAllFaults: clean}}) {
		t.Fatalf("an unresolved or unknown state is never a clean disarm")
	}
	// An arm whose effect is unknown is never a success, and an unknown state is as unknown.
	unknownArm := &remotev1.Operation{State: remotev1.OperationState_UNRESOLVED}
	if isSuccess(unknownArm) || !effectUnknown(unknownArm) || !effectUnknown(&remotev1.Operation{State: remotev1.OperationState(77)}) {
		t.Fatalf("an unresolved arm is never a success and its effect is unknown")
	}
	if isSuccess(&remotev1.Operation{State: remotev1.OperationState_SUCCEEDED}) {
		t.Fatalf("a success that carries no result is not one")
	}
}
