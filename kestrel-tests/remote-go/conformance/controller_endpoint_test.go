// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

const controllerFeature = "binding.controller-endpoint.v1"

// directController is a plan whose one administration exchange addresses the controller directly (a validate-only CreateTopics v7 routed DIRECT_CONTROLLER), with the
// answer it must have stated.
func directController(name string) *remotev1.ScenarioDefinition {
	d := scenarioDefinition(name)
	version := uint32(7)
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "admin", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Id: "open-admin", Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "admin"}}},
			{Id: "create", Kind: &remotev1.ActorAction_TopicAdmin{TopicAdmin: &remotev1.ActorTopicAdmin{Actor: "admin", Operation: remotev1.TopicAdminKind_TOPIC_ADMIN_KIND_CREATE,
				ValidateOnly: true, Route: remotev1.AdminRoute_ADMIN_ROUTE_DIRECT_CONTROLLER, Version: &version, TimeoutMillis: 20000,
				Resources: []*remotev1.ActorTopicAdminResource{{Topic: "fresh", Partitions: 1}}}}},
			{Id: "close-admin", Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "admin"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{
		Answers: []*remotev1.ActionAnswer{{Action: named("create"), Answer: &remotev1.ActionAnswer_TopicVerdicts{
			TopicVerdicts: &remotev1.TopicVerdictsAnswer{Verdicts: []*remotev1.TopicVerdictAnswer{{Topic: "fresh"}}}}}}}}}}
	return d
}

// S21, the controller endpoint (feature binding.controller-endpoint.v1; the counterpart of the Java HostContractTest row): a plan whose exchange addresses the controller
// directly needs a consumer that declares it uses the endpoint the target presents, and a target that presents one. kfake has one listener, which is the system under test's,
// and presents none, so against it the plan is refused at PREFLIGHT whatever a consumer declares, with a code that names which of the two is missing; a consumer that declares
// the route must list the feature. The handing of an endpoint a target presents is the row of the host contract (a backend that presents one) and of the reference binding.
func TestC286_aPlanThatAddressesTheControllerDirectlyNeedsAConsumerThatDeclaresTheEndpointAndATargetThatPresentsOneAndKfakePresentsNone(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	if !contains(features, controllerFeature) {
		t.Fatalf("the host offers the feature of the controller endpoint: %v", features)
	}
	d := directController("c286")
	declares := &remotev1.BindingDeclaration{Operations: []string{"open", "topic_admin", "close"}, ImplementationName: "controller-client", ImplementationVersion: "1.0.0", ControllerEndpoint: true}
	silent := &remotev1.BindingDeclaration{Operations: []string{"open", "topic_admin", "close"}, ImplementationName: "controller-client", ImplementationVersion: "1.0.0"}
	preflight := func(declaration *remotev1.BindingDeclaration, target *remotev1.ExecutionTarget) *remotev1.PreflightRunResponse {
		t.Helper()
		answer, err := f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, Target: target, RequiredFeatures: withContract(features),
			Binding: &remotev1.PreflightRunRequest_RemoteBinding{RemoteBinding: declaration}})
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
	// the consumer does not declare the route: the executor part refuses, naming the action, and nothing was asked of the target
	undeclared := preflight(silent, nil)
	if undeclared.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || undeclared.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("a plan that needs the controller against a consumer that does not declare the route is unsupported at preflight: %v", undeclared)
	}
	if executor := checkOf(t, undeclared, remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR); len(executor.GetDiagnostics()) != 1 || executor.GetDiagnostics()[0].GetCode() != "executor.controller-endpoint-unsupported" {
		t.Fatalf("the executor part names the refusal: %v", executor)
	}
	// declared, but the target (kfake) presents no controller endpoint: refused by the target part, with the capability named
	structural := preflight(declares, nil)
	if !canProceed(structural.GetStatus()) || structural.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
		t.Fatalf("structural depth does not ask the target; overall status is undeterminable and may proceed: %v", structural)
	}
	if target := checkOf(t, structural, remotev1.PreflightPart_PREFLIGHT_PART_TARGET); target.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE ||
		len(target.GetDiagnostics()) != 1 || (target.GetDiagnostics()[0].GetCode() != "target.not-asked" && target.GetDiagnostics()[0].GetCode() != "target.negotiated") {
		t.Fatalf("the binding declares the route: only the target can refuse, and structural depth does not ask it: %v", structural)
	}
	absent := preflight(declares, kfakeTarget())
	if absent.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || absent.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT ||
		!contains(absent.GetRefusal().GetMissingCapabilityIds(), "session.controller-endpoint") {
		t.Fatalf("a target that presents no controller endpoint is unsupported at preflight naming the capability: %v", absent)
	}
	if target := checkOf(t, absent, remotev1.PreflightPart_PREFLIGHT_PART_TARGET); len(target.GetDiagnostics()) != 1 || target.GetDiagnostics()[0].GetCode() != "target.controller-endpoint-unavailable" {
		t.Fatalf("the target part names the refusal: %v", target)
	}
	// the run ends the same way, with nothing provisioned: once its consumer has attached, which is when the target is asked
	id := f.createBound(t, "c286-absent", d, declares)
	f.attachBound(t, id, 1, "process-1")
	run := f.awaitTerminal(t, id)
	hasOutcome(t, run, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED)
	if !contains(run.GetOutcome().GetMissingCapabilityIds(), "session.controller-endpoint") {
		t.Fatalf("the outcome names the capability the target lacks: %v", run.GetOutcome())
	}
	// a consumer that declares the route must list the feature, or the host would read the declaration as one that does not use it
	unlisted := f.boundRequest(t, "c286-unlisted", d, declares)
	var listed []string
	for _, feature := range unlisted.RequiredFeatures {
		if feature != controllerFeature {
			listed = append(listed, feature)
		}
	}
	unlisted.RequiredFeatures = listed
	if _, err := f.scenarios().CreateBoundRun(f.h.principal(), unlisted); errorKindOf(err) != remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED {
		t.Fatalf("a declaration that uses the controller endpoint and does not list the feature is refused UNSUPPORTED: %v", err)
	}
}
