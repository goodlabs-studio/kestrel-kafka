// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// listOffsets sends one exact ListOffsets v7 to the partition's leader with a real client and reports the error code and the offset of the
// response it received, as the application observed them.
func listOffsets(t *testing.T, bootstrap string, timestamp int64, ordinal uint32) *remotev1.ActorWireObservation {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(bootstrap))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request := kmsg.NewPtrListOffsetsRequest()
	request.Version = 7
	request.ReplicaID = -1
	partition := kmsg.NewListOffsetsRequestTopicPartition()
	partition.Partition = 0
	partition.CurrentLeaderEpoch = -1
	partition.Timestamp = timestamp
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = "t"
	topic.Partitions = []kmsg.ListOffsetsRequestTopicPartition{partition}
	request.Topics = []kmsg.ListOffsetsRequestTopic{topic}
	response, err := request.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Topics) != 1 || len(response.Topics[0].Partitions) != 1 {
		t.Fatalf("ListOffsets answered %v", response)
	}
	answered := response.Topics[0].Partitions[0]
	offset := answered.Offset
	return &remotev1.ActorWireObservation{ActionOrdinal: ordinal, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_LIST_OFFSET,
		ErrorCodes: []int32{int32(answered.ErrorCode)}, Offset: &offset}
}

// #455: the exact-wire responses a typed plan declares are judged from what the client reports it received, and a response that is not
// reported is never a pass.
func TestC221_aTypedPlansDeclaredWireResponsesAreJudgedFromTheClientsReportAndAnOmittedOneIsNeverAPass(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	wire := &remotev1.ActorRef{Actor: "wire"}
	timestampLatest, timestampEarliest := int64(-1), int64(-2)
	earliest, latest := int64(0), int64(1)
	d := scenarioDefinition("c221")
	d.ActorWorkload = &remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "wire", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: wire}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "wire", Partition: 0, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WireListOffset{WireListOffset: &remotev1.ActorWireListOffset{Actor: "wire", Partition: 0, Version: 7,
				Timestamp: &timestampEarliest, ExpectedOffset: &earliest, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WireListOffset{WireListOffset: &remotev1.ActorWireListOffset{Actor: "wire", Partition: 0, Version: 7,
				Timestamp: &timestampLatest, ExpectedOffset: &latest, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: wire}},
		}}
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{
		{ActionOrdinal: 3, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_LIST_OFFSET, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}, Offset: &earliest},
		{ActionOrdinal: 4, Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_LIST_OFFSET, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}, Offset: &latest},
	}}}}}

	start := func(key string) (string, string) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: features, ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-wire"}})
		if err != nil {
			t.Fatalf("creating the run: %v", err)
		}
		id := runIDOf(t, op)
		bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
		produce(t, bootstrap)
		return id, bootstrap
	}
	signal := func(id string, responses ...*remotev1.ActorWireObservation) error {
		_, err := f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id, RequiredFeatures: features,
			ActorReport: &remotev1.ActorCompletionReport{CompletedActions: []uint32{1, 2, 3, 4, 5}, Actors: []*remotev1.ActorObservation{{Actor: "wire"}}, WireResponses: responses}})
		return err
	}
	// What the application's own client received, as it reports it.
	received := func(bootstrap string) (*remotev1.ActorWireObservation, *remotev1.ActorWireObservation) {
		return listOffsets(t, bootstrap, -2, 3), listOffsets(t, bootstrap, -1, 4)
	}

	omitted, _ := start("c221-omitted")
	if err := signal(omitted); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, omitted); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(got) {
		t.Fatalf("a bare completion cannot establish the responses: INVALID, never a pass: %v", got)
	}

	truthful, bootstrap := start("c221-truthful")
	first, second := received(bootstrap)
	if err := signal(truthful, first, second); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, truthful); !isRunPass(got) {
		t.Fatalf("what the client actually received matches the declared responses: %v", got)
	}

	partial, bootstrap := start("c221-partial")
	first, _ = received(bootstrap)
	if err := signal(partial, first); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, partial); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID {
		t.Fatalf("a response that is not reported is INVALID: %v", got)
	}

	differing, bootstrap := start("c221-differing-offset")
	first, second = received(bootstrap)
	wrong := int64(7)
	second.Offset = &wrong
	if err := signal(differing, first, second); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, differing); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a differing offset fails: %v", got)
	}

	errored, bootstrap := start("c221-differing-error")
	first, second = received(bootstrap)
	second.ErrorCodes = []int32{6}
	if err := signal(errored, first, second); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, errored); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a differing error code fails: %v", got)
	}

	refused, bootstrap := start("c221-refused")
	first, second = received(bootstrap)
	misplaced := proto.Clone(first).(*remotev1.ActorWireObservation)
	misplaced.ActionOrdinal = 1
	another := proto.Clone(first).(*remotev1.ActorWireObservation)
	another.Kind = remotev1.ActorWireKind_ACTOR_WIRE_KIND_PRODUCE
	unstated := proto.Clone(first).(*remotev1.ActorWireObservation)
	unstated.Kind = remotev1.ActorWireKind_ACTOR_WIRE_KIND_UNSPECIFIED
	noCode := proto.Clone(first).(*remotev1.ActorWireObservation)
	noCode.ErrorCodes = nil
	for name, responses := range map[string][]*remotev1.ActorWireObservation{
		"a receipt for an action that is not a wire request": {misplaced, second},
		"a receipt of another kind":                          {another, second},
		"an unstated kind":                                   {unstated, second},
		"a response without an error code":                   {noCode, second},
		"a response reported twice":                          {first, first, second},
	} {
		if err := signal(refused, responses...); err == nil {
			t.Fatalf("%s must be refused", name)
		} else {
			mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		}
	}
	if err := signal(refused, first, second); err != nil {
		t.Fatalf("a refused report changed nothing, so a valid one is still accepted: %v", err)
	}
	if got := f.awaitTerminal(t, refused); !isRunPass(got) {
		t.Fatalf("the run passes with the valid responses: %v", got)
	}
}
