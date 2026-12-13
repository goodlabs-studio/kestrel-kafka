// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// #455: a submitted definition whose typed plan declares reads or exact-wire responses cannot omit the assertion that judges them, so
// it cannot obtain a verdict without the observation. The same definition stating the assertion is accepted.
func TestC222_aSubmittedDefinitionThatDeclaresReadsOrWireResponsesWithoutTheAssertionThatJudgesThemIsRefused(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	uncommitted := remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED
	hello := "hello"
	writer := &remotev1.ActorRef{Actor: "writer"}
	wire := &remotev1.ActorRef{Actor: "wire"}
	timestampLatest, latest := int64(-1), int64(1)

	reads := scenarioDefinition("c222-reads")
	reads.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_Readback{Readback: &remotev1.CatalogueReadback{Isolation: uncommitted,
				Extent: []*remotev1.ReadExtent{{Partition: 0, Records: 1}}}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	readAssertion := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorRead{ActorRead: &remotev1.ActorReadAssertion{Reads: []*remotev1.ActorReadExpectation{
		{Action: ord(2), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READBACK, Isolation: uncommitted, Topics: []*remotev1.ActorTopicPrefix{{Topic: "t",
			Records: []*remotev1.CatalogueExpectedRecord{{Partition: 0, Offset: 0, Value: hello}}}}},
	}}}}

	wires := scenarioDefinition("c222-wire")
	wires.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "wire", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: wire}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "wire", Partition: 0, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WireListOffset{WireListOffset: &remotev1.ActorWireListOffset{Actor: "wire", Partition: 0, Version: 7,
				Timestamp: &timestampLatest, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: wire}},
		}})
	wireAssertion := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{
		{Action: ord(3), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_LIST_OFFSET, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}, Offset: &latest},
	}}}}

	for _, omitted := range []*remotev1.ScenarioDefinition{reads, wires} {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: omitted, RequiredFeatures: withContract(features)})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		_, err = f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: omitted.Name, Definition: omitted, Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-judgment"}})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	reads.Assertions = append(reads.Assertions, readAssertion)
	wires.Assertions = append(wires.Assertions, wireAssertion)
	for _, stated := range []*remotev1.ScenarioDefinition{reads, wires} {
		if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: stated, RequiredFeatures: withContract(features)}); err != nil {
			t.Fatalf("%s states the assertion that judges what its plan declares: %v", stated.Name, err)
		}
	}
}

// S21: an exact-wire request is the request and nothing else; the definition states what each must answer, exactly once, in the kind of the request.
func TestC272_anExactWireRequestHoldsNoExpectationAndTheDefinitionMustStateWhatItMustAnswerExactlyOnce(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	wire := &remotev1.ActorRef{Actor: "wire"}
	base := scenarioDefinition("c272")
	base.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "wire", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: wire}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "wire", Partition: 0, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WireProduce{WireProduce: &remotev1.ActorWireProduce{Actor: "wire", Partition: 0, Version: 7, Value: "x", TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: wire}},
		}})
	states := func(ordinal uint32, kind remotev1.ActorWireKind) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{
			{Action: ord(ordinal), Kind: kind, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}}}}}}
	}
	produce := remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE
	with := func(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Workload = base.Workload
		d.Assertions = assertions
		return d
	}
	for why, definition := range map[string]*remotev1.ScenarioDefinition{
		"no expectation":                          with("c272-none"),
		"another kind":                            with("c272-kind", states(3, remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP)),
		"an action that is no exact-wire request": with("c272-foreign", states(3, produce), states(1, produce)),
		"two statements for one request":          with("c272-twice", states(3, produce), states(3, produce)),
	} {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: definition, RequiredFeatures: withContract(features)})
		if err == nil {
			t.Fatalf("%s was admitted", why)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: with("c272-ok", states(3, produce)), RequiredFeatures: withContract(features)}); err != nil {
		t.Fatalf("a definition that states what the request must answer is valid: %v", err)
	}
}

// S21: an operation that has an answer is the request and nothing else; the definition states what it must answer, exactly once, in the kind of the operation.
func TestC273_anOperationWithAnAnswerHoldsNoExpectationAndTheDefinitionMustStateItExactlyOnceInItsKind(t *testing.T) {
	f := newFixture(t)
	features := append(f.hostFeatures(t), "scenario.action-answers.v1")
	probe := &remotev1.ActorRef{Actor: "probe"}
	base := scenarioDefinition("c273")
	base.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: probe}},
			{Kind: &remotev1.ActorAction_WireMetadata{WireMetadata: &remotev1.ActorWireMetadata{Actor: "probe", Topic: "t", Version: 12, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: probe}},
		}})
	metadata := func(ordinal uint32) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{{
			Action: ord(ordinal), Answer: &remotev1.ActionAnswer_Metadata{Metadata: &remotev1.MetadataAnswer{TopicError: 0}}}}}}}
	}
	listOffset := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{{
		Action: ord(2), Answer: &remotev1.ActionAnswer_ListOffset{ListOffset: 1}}}}}}
	with := func(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Workload = base.Workload
		d.Assertions = assertions
		return d
	}
	for why, definition := range map[string]*remotev1.ScenarioDefinition{
		"no answer":                       with("c273-none"),
		"another kind":                    with("c273-kind", listOffset),
		"an action that has no answer":    with("c273-foreign", metadata(2), metadata(1)),
		"two statements for one operation": with("c273-twice", metadata(2), metadata(2)),
	} {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: definition, RequiredFeatures: withContract(features)})
		if err == nil {
			t.Fatalf("%s was admitted", why)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: with("c273-ok", metadata(2)), RequiredFeatures: withContract(features)}); err != nil {
		t.Fatalf("a definition that states what the operation must answer is valid: %v", err)
	}
}

// S21: every operation that has a result to judge is judged by exactly one statement or explicitly observed only, in every family; omission never means "unrestricted".
func TestC274_everyOperationThatHasAResultIsJudgedByExactlyOneStatementOrExplicitlyObservedOnly(t *testing.T) {
	f := newFixture(t)
	features := append(f.hostFeatures(t), "scenario.action-answers.v1")
	probe := &remotev1.ActorRef{Actor: "probe"}
	base := scenarioDefinition("c274")
	base.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: probe}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "probe", Partition: 0, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_LookupCoordinator{LookupCoordinator: &remotev1.ActorLookupCoordinator{Actor: "probe", Kind: remotev1.CoordinatorKind_COORDINATOR_KIND_GROUP, Version: 4, KeyNames: []string{"g"}, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WireProduce{WireProduce: &remotev1.ActorWireProduce{Actor: "probe", Partition: 0, Version: 7, Value: "x", TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: probe}},
		}})
	observed := func(ordinal uint32) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{{
			Action: ord(ordinal), Answer: &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}}}}}}
	}
	wireAny := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{{
		Action: ord(4), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_ANY}}}}}
	with := func(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Workload = base.Workload
		d.Assertions = assertions
		return d
	}
	for why, definition := range map[string]*remotev1.ScenarioDefinition{
		"a coordinator lookup that nothing judges":                         with("c274-none", wireAny),
		"an observed-only statement for an action with no result to judge": with("c274-open", observed(3), observed(1), wireAny),
		"an observed-only statement for an exact-wire request":             with("c274-wire", observed(3), observed(4)),
		"two statements for one operation":                                 with("c274-twice", observed(3), observed(3), wireAny),
	} {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: definition, RequiredFeatures: withContract(features)})
		if err == nil {
			t.Fatalf("%s was admitted", why)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: with("c274-ok", observed(3), wireAny), RequiredFeatures: withContract(features)}); err != nil {
		t.Fatalf("a definition that states each operation, one of them as observed only, is valid: %v", err)
	}
}

// S21: an observation that polls or waits is the request and nothing else (when to stop, whether to record errors); the definition states what it must have returned or seen,
// exactly once, in the kind of the operation, in agreement with the stop condition of the request.
func TestC275_anObservationThatPollsOrWaitsHoldsNoExpectationAndTheDefinitionMustStateWhatItMustHaveShownExactlyOnceInItsKind(t *testing.T) {
	f := newFixture(t)
	features := append(f.hostFeatures(t), "scenario.action-answers.v1")
	reader := &remotev1.ActorRef{Actor: "reader"}
	base := scenarioDefinition("c275")
	base.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "reader", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_SUBSCRIBED_CONSUMER}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: reader}},
			// when to stop and whether to record errors: no record, no value and no error policy is on the request
			{Kind: &remotev1.ActorAction_PollNative{PollNative: &remotev1.ActorPollNative{Actor: "reader", Mode: remotev1.ActorPollMode_ACTOR_POLL_MODE_CONTAINS_VALUE, Value: "v", TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: reader}},
		}})
	statement := func(answer *remotev1.PolledAnswer) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{{
			Action: ord(2), Answer: &remotev1.ActionAnswer_Polled{Polled: answer}}}}}}
	}
	contains := func(value string) *remotev1.PolledAnswer {
		return &remotev1.PolledAnswer{Delivery: &remotev1.PolledAnswer_Contains{Contains: value}}
	}
	listOffset := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{{
		Action: ord(2), Answer: &remotev1.ActionAnswer_ListOffset{ListOffset: 1}}}}}}
	with := func(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Workload = base.Workload
		d.Assertions = assertions
		return d
	}
	for why, definition := range map[string]*remotev1.ScenarioDefinition{
		"no statement":                                    with("c275-none"),
		"another kind of answer":                          with("c275-kind", listOffset),
		"a statement that disagrees with the stop value":  with("c275-stop", statement(contains("other"))),
		"two statements for one operation":                with("c275-twice", statement(contains("v")), statement(contains("v"))),
		"errors permitted by a request that records none": with("c275-errors", statement(&remotev1.PolledAnswer{Delivery: &remotev1.PolledAnswer_Contains{Contains: "v"}, Errors: remotev1.PollErrorPolicy_POLL_ERROR_POLICY_ANY})),
	} {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: definition, RequiredFeatures: withContract(features)})
		if err == nil {
			t.Fatalf("%s was admitted", why)
		}
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: with("c275-ok", statement(&remotev1.PolledAnswer{Delivery: &remotev1.PolledAnswer_Contains{Contains: "v"}, Errors: remotev1.PollErrorPolicy_POLL_ERROR_POLICY_UNSPECIFIED})), RequiredFeatures: withContract(features)}); err != nil {
		t.Fatalf("a definition that states what the poll must have returned is valid: %v", err)
	}
}
