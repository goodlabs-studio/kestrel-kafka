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
				Records: []*remotev1.CatalogueExpectedRecord{{Partition: 0, Offset: 0, Value: hello}}}}},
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
				Timestamp: &timestampLatest, ExpectedOffset: &latest, TimeoutMillis: 5000}}},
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
