// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The response patch row of the shared consumer contract (C150): a rule changes only what one answer reports.

func metadataPatchRule(id string, phase remotev1.RequestPhase, patches ...*remotev1.ResponsePatchSpec) *remotev1.FaultRuleSpec {
	api := int32(3)
	return &remotev1.FaultRuleSpec{
		RuleId:   id,
		Selector: &remotev1.FaultSelector{ApiKey: &api, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    phase,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_PatchResponse{
			PatchResponse: &remotev1.PatchResponseAction{Patches: patches}}},
	}
}

func dropBrokerPatch(broker *int32) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_DropBroker{DropBroker: &remotev1.DropBrokerPatch{BrokerId: broker}}}
}

func corruptionPatch(mode *remotev1.FrameCorruption) *remotev1.ResponsePatchSpec {
	return &remotev1.ResponsePatchSpec{Patch: &remotev1.ResponsePatchSpec_CorruptFrame{
		CorruptFrame: &remotev1.FrameCorruptionPatch{Mode: mode}}}
}

func TestC152_aFrameCorruptionIsArmedOnlyAtBeforeSendAsTheOnlyPatchAndSpoilsOneAnswer(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	garbage := remotev1.FrameCorruption_FRAME_CORRUPTION_GARBAGE_BODY
	unspecified := remotev1.FrameCorruption_FRAME_CORRUPTION_UNSPECIFIED
	one := int32(1)

	_, err := f.armRaw(id, "a1", metadataPatchRule("p1", phaseBeforeApply, corruptionPatch(&garbage)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a2", metadataPatchRule("p2", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, corruptionPatch(nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a3", metadataPatchRule("p3", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, corruptionPatch(&unspecified)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a4", metadataPatchRule("p4", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, corruptionPatch(&garbage), dropBrokerPatch(&one)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	for _, key := range []string{"a1", "a2", "a3", "a4"} {
		f.assertNoRecord(t, id, key)
	}

	f.arm(t, id, "a5", metadataPatchRule("p5", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, corruptionPatch(&garbage)))
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	spoiled := kmsg.NewPtrMetadataResponse()
	spoiled.SetVersion(5)
	if err := spoiled.ReadFrom(rawAnswer(t, addr, req, 5)); err == nil && len(spoiled.Brokers) > 0 {
		t.Fatalf("the spoiled answer is a body that is not a response: %+v", spoiled.Brokers)
	}
	if again := metadataAt(t, addr); len(again.Brokers) == 0 {
		t.Fatalf("the rule fired once and the next answer is the genuine one")
	}
	fired := f.waitFault(t, id, "p5", waitFired, 20000)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	if fired.GetFired().GetFaultApplied().GetPhase() != remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
		t.Fatalf("the wait returns the corruption at the before-send phase: %v", fired)
	}
	life := lifeOf(eventsOf(t, finished), "p5")
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(life.armed) != 1 || len(life.applied) != 1 {
		t.Fatalf("the trace shows the rule armed and applied once and nothing stays armed: %+v", life)
	}
}

func metadataAt(t *testing.T, addr string) *kmsg.MetadataResponse {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 5)); err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestC150_aResponsePatchChangesOnlyWhatOneAnswerReportsIsArmedOnlyAtBeforeSendAndAnOperationOfAnotherApiIsRefusedUnsupported(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Brokers = 2
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	one, zero := int32(1), int32(0)

	_, err = f.armRaw(id, "a1", metadataPatchRule("p1", phaseBeforeApply, dropBrokerPatch(&one)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a2", metadataPatchRule("p2", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.armRaw(id, "a3", metadataPatchRule("p3", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, dropBrokerPatch(nil)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	for _, key := range []string{"a1", "a2", "a3"} {
		f.assertNoRecord(t, id, key)
	}
	if got := len(metadataAt(t, addr).Brokers); got != 2 {
		t.Fatalf("nothing was armed: the cluster answers with both brokers: %d", got)
	}

	// An operation that belongs to another API is refused naming its id, never ignored.
	api0 := int32(0)
	wrongAPI := metadataPatchRule("p4", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, dropBrokerPatch(&one))
	wrongAPI.Selector.ApiKey = &api0
	_, err = f.armRaw(id, "a4", wrongAPI)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if d := errorDetail(err); d == nil || !contains(d.GetMissingCapabilityIds(), "fault.before-send.patch.api-0.drop-broker") {
		t.Fatalf("the refusal names the id the session lacks: %v", err)
	}
	f.assertNoRecord(t, id, "a4")

	f.arm(t, id, "a5", metadataPatchRule("p5", remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND, dropBrokerPatch(&one)))
	patched := metadataAt(t, addr)
	if len(patched.Brokers) != 1 || patched.Brokers[0].NodeID != zero {
		t.Fatalf("the patched answer omits broker 1: %+v", patched.Brokers)
	}
	if again := metadataAt(t, addr); len(again.Brokers) != 2 {
		t.Fatalf("the rule fired once and the cluster was never changed: %+v", again.Brokers)
	}
	fired := f.waitFault(t, id, "p5", waitFired, 20000)
	cleaned := f.disarmAll(t, id, "x1")
	finished := f.finish(t, id, "f")
	if fired.GetFired().GetFaultApplied().GetPhase() != remotev1.RequestPhase_REQUEST_PHASE_BEFORE_SEND || fired.GetFired().GetFaultApplied().GetActionKind() != "patch-response" {
		t.Fatalf("the wait returns the patch at the before-send phase: %v", fired)
	}
	life := lifeOf(eventsOf(t, finished), "p5")
	if len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 || len(life.armed) != 1 || len(life.matched) != 1 || len(life.applied) != 1 {
		t.Fatalf("the trace shows the rule armed, matched and applied once and nothing stays armed: %+v", life)
	}
}
