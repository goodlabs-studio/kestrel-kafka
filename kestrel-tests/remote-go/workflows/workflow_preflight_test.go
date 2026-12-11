// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"slices"
	"testing"

	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

const preflight = "scenario.preflight.v1"

// Workflow W8: before it runs anything a consumer asks the host whether a run can be made, and is answered part by part. The answer is
// a refusal or the absence of one, never a verdict and never qualification, and the host provisions nothing to give it.
func TestWorkflowPreflight_RefusalsAreStructuredAndNothingIsProvisioned(t *testing.T) {
	s := connect(t)
	features := []string{preflight}
	external := func(d *remotev1.ScenarioDefinition, withTarget bool) *remotev1.PreflightRunRequest {
		request := &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
			Binding: &remotev1.PreflightRunRequest_External{External: &remotev1.ActorBinding{}}}
		if withTarget {
			request.Target = target()
		}
		return request
	}

	// A definition the host can run on the target: established, at the depth the request asked for, and it says what it did not ask.
	established, err := s.scenarios.PreflightRun(s.ctx, external(definition("preflight"), true))
	if err != nil {
		t.Fatal(err)
	}
	if established.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED || established.GetDepth() != remotev1.PreflightDepth_PREFLIGHT_DEPTH_TARGET {
		t.Fatalf("the registered backend's static answer: %v", established)
	}
	var notice string
	for _, check := range established.GetChecks() {
		if check.GetPart() == remotev1.PreflightPart_PREFLIGHT_PART_TARGET && len(check.GetDiagnostics()) > 0 {
			notice = check.GetDiagnostics()[0].GetCode()
		}
	}
	if notice != "target.static-only" {
		t.Fatalf("established says it is the static answer only, never qualification: %v", established)
	}

	// A fault the backend does not implement: Unsupported at PREFLIGHT naming it, before any cluster exists.
	code, api, topic, partition := int32(99), int32(0), "t", uint32(0)
	unsupported := definition("preflight-unsupported")
	unsupported.Steps = slices.Concat([]*remotev1.ScenarioStep{{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: &remotev1.FaultRuleSpec{
		RuleId: "r1", Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1,
			Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:  remotev1.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}}}}}},
		unsupported.Steps)
	refused, err := s.scenarios.PreflightRun(s.ctx, external(unsupported, true))
	if err != nil {
		t.Fatal(err)
	}
	if refused.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || refused.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		refused.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT || len(refused.GetRefusal().GetMissingCapabilityIds()) == 0 {
		t.Fatalf("a capability the backend lacks is Unsupported at PREFLIGHT: %v", refused)
	}

	// A combination that cannot run: a declared workload with nobody to perform it. Invalid, in the binding part.
	none, err := s.scenarios.PreflightRun(s.ctx, &remotev1.PreflightRunRequest{Definition: definition("preflight-none"), RequiredFeatures: withContract(features),
		Binding: &remotev1.PreflightRunRequest_None{None: &emptypb.Empty{}}})
	if err != nil || none.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID {
		t.Fatalf("a binding that does not fit the definition is Invalid: %v %v", none, err)
	}
}
