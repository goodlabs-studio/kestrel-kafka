// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"testing"

	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// A multi-partition offset commit and fetch that address a named topic (#525, S24e; S17 gap 4), over the remote API: the group tool commits two partitions of the second topic and fetches
// them, and fetches a partition of the primary topic that holds no commit; every receipt names the topic the request addressed, and the committed offsets the engine reads from the
// broker are judged per topic. The same experiment is authored by the Java side (MultiTopicPartitionedOffsetTest).
func multiTopicOffsetDefinition() *remotev1.ScenarioDefinition {
	ref := func(id string) *remotev1.ActionRef { return &remotev1.ActionRef{Id: id} }
	tp := func(topic string, partition uint32) *remotev1.TopicPartitionRef {
		return &remotev1.TopicPartitionRef{Topic: topic, Partition: partition}
	}
	committer := &remotev1.ActorRef{Actor: "committer"}
	offset := func(partition uint32, value int64) *remotev1.ActorPartitionOffset {
		return &remotev1.ActorPartitionOffset{Partition: partition, Offset: &value}
	}
	absent := &remotev1.ActorPartitionOffset{Partition: 0, Absent: true}
	expected := func(id string, offsets ...*remotev1.ActorPartitionOffset) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_PartitionedOffset{PartitionedOffset: &remotev1.PartitionedOffsetAssertion{Actor: "committer", Action: ref(id), Expected: offsets}}}
	}
	return &remotev1.ScenarioDefinition{SchemaVersion: 1, Name: "second-topic-partitioned-offsets", DeadlineMillis: 120000,
		Cluster: &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "orders", Partitions: 2}, {Name: "audit", Partitions: 2}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		Workload: &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: &remotev1.ActorWorkload{Topic: "orders",
			Actors: []*remotev1.WorkloadActor{{Id: "committer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE, Group: "audit-group"}},
			Actions: []*remotev1.ActorAction{
				{Id: "open-committer", Kind: &remotev1.ActorAction_Open{Open: committer}},
				{Id: "ready", Kind: &remotev1.ActorAction_Checkpoint{Checkpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "ready"}}},
				{Id: "discover", Kind: &remotev1.ActorAction_GroupExchange{GroupExchange: &remotev1.ActorGroupExchange{Actor: "committer", Operation: remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_DISCOVER,
					TimeoutMillis: 20000, CoordinatorWitness: "coordinator-start"}}},
				{Id: "commit", Kind: &remotev1.ActorAction_PartitionedOffsetCommit{PartitionedOffsetCommit: &remotev1.ActorPartitionedOffsetCommit{Actor: "committer", TimeoutMillis: 20000, Topic: "audit",
					Offsets: []*remotev1.ActorCommitOffset{{Partition: 0, Offset: 5}, {Partition: 1, Offset: 6}}}}},
				{Id: "fetch-audit", Kind: &remotev1.ActorAction_PartitionedOffsetFetch{PartitionedOffsetFetch: &remotev1.ActorPartitionedOffsetFetch{Actor: "committer", TimeoutMillis: 20000, Topic: "audit", Partitions: []uint32{0, 1}}}},
				{Id: "fetch-orders", Kind: &remotev1.ActorAction_PartitionedOffsetFetch{PartitionedOffsetFetch: &remotev1.ActorPartitionedOffsetFetch{Actor: "committer", TimeoutMillis: 20000, Partitions: []uint32{0}}}},
				{Id: "close-committer", Kind: &remotev1.ActorAction_Close{Close: committer}},
			}}}},
		Steps: []*remotev1.ScenarioStep{startWorkloadStepOf(),
			{Kind: &remotev1.ScenarioStep_AwaitWorkloadCheckpoint{AwaitWorkloadCheckpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "ready"}}},
			{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: "coordinator-start", Timing: remotev1.WitnessTiming_WITNESS_TIMING_WHEN_REACHED,
				Minimum: remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER, Query: &remotev1.StateQuery{Kind: &remotev1.StateQuery_Topology{Topology: &remotev1.TopologyQuery{Groups: []string{"audit-group"}}}}}}},
			{Kind: &remotev1.ScenarioStep_ResumeWorkload{ResumeWorkload: &remotev1.ResumeWorkloadStep{Name: "ready"}}}, awaitWorkloadStepOf(),
			{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: "committed-offsets", Timing: remotev1.WitnessTiming_WITNESS_TIMING_AFTER_WORKLOAD,
				Minimum: remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER, Query: &remotev1.StateQuery{Kind: &remotev1.StateQuery_CommittedOffsets{CommittedOffsets: &remotev1.CommittedOffsetsQuery{
					Group: "audit-group", Partitions: []*remotev1.TopicPartitionRef{tp("audit", 0), tp("audit", 1), tp("orders", 0)}}}}}}}},
		Assertions: []*remotev1.ScenarioAssertion{
			{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{
				{Action: ref("discover"), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}}}}}},
			expected("commit", offset(0, 5), offset(1, 6)), expected("fetch-audit", offset(0, 5), offset(1, 6)), expected("fetch-orders", absent),
			{Kind: &remotev1.ScenarioAssertion_StateInvariant{StateInvariant: &remotev1.StateInvariantAssertion{Name: "the committed offsets are the audit topic's alone", Invariants: []*remotev1.StateInvariantSpec{
				{Kind: &remotev1.StateInvariantSpec_CommittedOffset{CommittedOffset: &remotev1.CommittedOffsetInvariant{Witness: "committed-offsets", Partition: tp("audit", 0), Comparison: remotev1.StateComparison_STATE_COMPARISON_EXACTLY, Value: proto.Uint64(5)}}},
				{Kind: &remotev1.StateInvariantSpec_CommittedOffset{CommittedOffset: &remotev1.CommittedOffsetInvariant{Witness: "committed-offsets", Partition: tp("audit", 1), Comparison: remotev1.StateComparison_STATE_COMPARISON_EXACTLY, Value: proto.Uint64(6)}}},
				{Kind: &remotev1.StateInvariantSpec_CommittedAbsent{CommittedAbsent: &remotev1.CommittedAbsentInvariant{Witness: "committed-offsets", Partition: tp("orders", 0)}}}}}}}}}
}

func runMultiTopicOffsets(t *testing.T, key string, defect rb.GroupDefect) *remotev1.Run {
	s := connect(t)
	binding := rb.NewGroupClient(defect).Binding()
	declaration := binding.Declaration("group-client", "1.0.0")
	d := multiTopicOffsetDefinition()
	if pre := s.preflightBound(t, d, declaration); pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the registered operations perform the plan: %v", pre)
	}
	run := s.createBound(t, key, d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if err := <-ended; err != nil {
		t.Logf("the binding session ended: %v", err)
	}
	return result
}

func TestWorkflowBind_AGroupToolCommitsAndFetchesTheOffsetsOfTheTopicItIsToldAndEachTopicsEvidenceIsItsOwn(t *testing.T) {
	if result := runMultiTopicOffsets(t, "bind-multi-topic-offsets", rb.GroupHonest); !passed(result) {
		t.Fatalf("a tool that commits to the topic each request addresses and names it passes on the broker's committed offsets per topic: %v", result.GetOutcome())
	}
}

// Negative control: a tool that commits to the primary topic and reports the topic it was asked is failed by the committed offsets the engine reads from the broker.
func TestWorkflowBind_AGroupToolThatCommitsToAnotherTopicThanItReportsIsFailedOnTheBrokersCommittedOffsets(t *testing.T) {
	result := runMultiTopicOffsets(t, "bind-multi-topic-offsets-primary", rb.CommitsThePrimaryTopic)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
}

// Negative control: a tool that reports nothing of its exchanges is invalid and never a pass.
func TestWorkflowBind_AGroupToolThatReportsNothingOfItsOffsetExchangesIsInvalidAndNeverAPass(t *testing.T) {
	result := runMultiTopicOffsets(t, "bind-multi-topic-offsets-silent", rb.ForgetsToReport)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}
