// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The reader row of the fault contract (C54, B5): how a Go consumer reads a wait result, a fault state and a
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

func TestC55_aHostStartedWithoutFaultsIsExactlyThePreviousSurfaceAndAHostWithFaultsAdvertisesTheFaultFeatures(t *testing.T) {
	faultFeatures := []string{"fault.v1", "fault.action.return-error.v1", "fault.action.disconnect-connection.v1", "fault.action.observe.v1"}
	with := newFixture(t)
	capsWith, err := with.clients.host.GetCapabilities(with.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range faultFeatures {
		if !contains(capsWith.GetSupportedFeatures(), feature) {
			t.Fatalf("a host with faults advertises %s: %v", feature, capsWith.GetSupportedFeatures())
		}
	}

	f := newFixture(t, "--no-faults")
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, feature := range caps.GetSupportedFeatures() {
		if strings.HasPrefix(feature, "fault.") {
			t.Fatalf("a host without faults advertises %s", feature)
		}
	}
	if !contains(caps.GetSupportedFeatures(), "witness.v1") {
		t.Fatalf("witnesses are a separate switch: %v", caps.GetSupportedFeatures())
	}
	_, err = f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{RequiredFeatures: []string{"fault.v1"}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); len(got) != 1 || got[0] != "fault.v1" {
		t.Fatalf("the refusal names the feature the host lacks: %v", got)
	}
	required := createRequest("k1", f.sess)
	required.RequiredFeatures = []string{"fault.v1"}
	_, err = f.clients.sessions.CreateSession(f.h.principal(), required)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	id := f.create(t, "k2").GetSessionId()
	// The service is not served: a standard UNIMPLEMENTED, which carries no typed detail and is read as unsupported.
	_, err = f.armRaw(id, "a1", returnsError("r1"))
	if status.Code(err) != codes.Unimplemented || errorDetail(err) != nil {
		t.Fatalf("a host without faults does not serve the service: %v", err)
	}
	// Every earlier call is served unchanged.
	if w, err := f.readState(id, offsetsQuery(ref("t", 0)), atLeast); err != nil || readWitness(w) != witnessPresent {
		t.Fatalf("a witness must still be served: %v %v", w, err)
	}
	finished, err := f.clients.sessions.FinishSession(as(f.sess), &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "f"})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("a B1 call must still be served: %v %v", finished, err)
	}
}
