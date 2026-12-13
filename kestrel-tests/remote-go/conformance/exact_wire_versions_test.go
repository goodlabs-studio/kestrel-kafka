// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

const exactWireVersionsFeature = "scenario.exact-wire-versions.v1"

// exactWireDefinition is a plan whose one exact-wire request is a Produce at version (actions: 1 open, 2 connect, 3 Produce, 4 close),
// judged to be answered without error.
func exactWireDefinition(name string, version uint32) *remotev1.ScenarioDefinition {
	wire := &remotev1.ActorRef{Actor: "wire"}
	noError := int32(0)
	d := scenarioDefinition(name)
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "wire", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: wire}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "wire", Partition: 0, TimeoutMillis: 1000}}},
			{Kind: &remotev1.ActorAction_WireProduce{WireProduce: &remotev1.ActorWireProduce{Actor: "wire", Partition: 0, Version: version, Value: "x", ExpectedError: &noError, TimeoutMillis: 1000}}},
			{Kind: &remotev1.ActorAction_Close{Close: wire}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{
		Responses: []*remotev1.ActorWireExpectation{{Action: ord(3), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}}},
	}}}}
	return d
}

func (f *fixture) exactWireRun(key string, version uint32, features []string) (*remotev1.Operation, error) {
	return f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: exactWireDefinition(key, version), Target: kfakeTarget(),
		RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-wire"}})
}

// S20: the target, not the action, is the judge of which protocol versions exist.
func TestC270_aDefinitionThatExchangesAnExactWireVersionRequiresTheFeatureThatMakesTheTargetTheJudgeOfThatVersion(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	var without []string
	listed := false
	for _, feature := range features {
		if feature == exactWireVersionsFeature {
			listed = true
			continue
		}
		without = append(without, feature)
	}
	if !listed {
		t.Fatalf("the host advertises %s: %v", exactWireVersionsFeature, features)
	}
	// a client that does not list the feature cannot create the run: a host without it would hold the action to the version range of its own codec
	_, err := f.exactWireRun("c270-without", 7, without)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// a version no codec of ours ever had is no longer refused as malformed: the target is asked, and a run that lists the feature is created
	op, err := f.exactWireRun("c270-listed", 9, features)
	if err != nil {
		t.Fatalf("a version that is a protocol version is a request the target judges: %v", err)
	}
	if got := f.getRun(t, runIDOf(t, op)); got.GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
		t.Fatalf("a request at a version the target supports starts a run: %v", got)
	}
	// a request that cannot be a version of the protocol at all is still malformed
	_, err = f.exactWireRun("c270-malformed", 70000, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC271_aVersionTheTargetDoesNotSupportEndsTheRunInapplicableBeforeAnythingIsProvisionedAndASupportedOneRunsAtExactlyThatVersion(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	// no Kafka release has Produce version 99: kfake presents the versions of the release it was asked for, so the run ends before any cluster is provisioned
	op, err := f.exactWireRun("c271-unsupported", 99, features)
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	refused := f.awaitTerminal(t, runIDOf(t, op))
	hasOutcome(t, refused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INAPPLICABLE)
	if detail := refused.GetOutcome().GetDetail(); !strings.Contains(detail, "Produce") || !strings.Contains(detail, "99") {
		t.Fatalf("the refusal names the API and the version it was asked for, never another: %q", detail)
	}
	if len(refused.GetBootstrapServers()) != 0 {
		t.Fatalf("no cluster was provisioned to find out: %v", refused)
	}
	// a version inside what the release presents runs at exactly that version and is judged from the report
	op, err = f.exactWireRun("c271-supported", 7, features)
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	id := runIDOf(t, op)
	produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
	noError := int32(0)
	report := &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4), Actors: []*remotev1.ActorObservation{{Actor: "wire"}},
		WireResponses: []*remotev1.ActorWireObservation{{Action: ord(3), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE, ErrorCodes: []int32{noError}}}}
	if _, err := f.signal(actorSignal(id, report, features...)); err != nil {
		t.Fatalf("reporting the completion: %v", err)
	}
	if got := f.awaitTerminal(t, id); !isRunPass(got) {
		t.Fatalf("a version the target supports runs and is judged from the report: %v", got.GetOutcome())
	}
}
