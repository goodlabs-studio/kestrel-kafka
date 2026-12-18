// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"google.golang.org/protobuf/proto"

	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// A native offset lookup that addresses a named topic (#525, S24f; S17 gap 4), over the remote API: one producer writes one record to the primary topic and two to the second, a direct
// consumer asks for the latest offset of the second topic, its first offset and the latest offset of the primary topic, and each answer is the definition's statement. Every receipt names the
// topic its lookup addressed. The same experiment is authored by the Java side (MultiTopicOffsetLookupTest).
func multiTopicOffsetLookupDefinition() *remotev1.ScenarioDefinition {
	partition := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	ref := func(id string) *remotev1.ActionRef { return &remotev1.ActionRef{Id: id} }
	writer, reader := &remotev1.ActorRef{Actor: "writer"}, &remotev1.ActorRef{Actor: "reader"}
	timestamp := func(v int64) *int64 { return &v }
	list := func(id, topic string, ts int64) *remotev1.ActorAction {
		return &remotev1.ActorAction{Id: id, Kind: &remotev1.ActorAction_NativeListOffset{NativeListOffset: &remotev1.ActorNativeListOffset{Actor: "reader", Partition: 0, Timestamp: timestamp(ts), TimeoutMillis: 30000, Topic: topic}}}
	}
	answer := func(id string, offset int64) *remotev1.ActionAnswer {
		return &remotev1.ActionAnswer{Action: ref(id), Answer: &remotev1.ActionAnswer_ListOffset{ListOffset: offset}}
	}
	return &remotev1.ScenarioDefinition{SchemaVersion: 1, Name: "second-topic-offset-lookups", DeadlineMillis: 120000,
		Cluster: &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "orders", Partitions: 1}, {Name: "audit", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		Workload: &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: &remotev1.ActorWorkload{Topic: "orders",
			Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}, {Id: "reader", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER}},
			Actions: []*remotev1.ActorAction{
				{Id: "open-writer", Kind: &remotev1.ActorAction_Open{Open: writer}},
				{Id: "send-orders", Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{{Partition: partition, Value: "o-1"}}}}},
				{Id: "send-audit", Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Topic: "audit", Records: []*remotev1.ActorRecordInput{{Partition: partition, Value: "a-1"}, {Partition: partition, Value: "a-2"}}}}},
				{Id: "close-writer", Kind: &remotev1.ActorAction_Close{Close: writer}},
				{Id: "open-reader", Kind: &remotev1.ActorAction_OpenDirectConsumer{OpenDirectConsumer: &remotev1.ActorOpenDirectConsumer{Actor: "reader",
					Partitions: []*remotev1.DirectPartitionPosition{{Partition: 0, Offset: proto.Int64(0)}}, Reset_: remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_EARLIEST}}},
				list("latest-audit", "audit", -1), list("earliest-audit", "audit", -2), list("latest-orders", "", -1),
				{Id: "close-reader", Kind: &remotev1.ActorAction_Close{Close: reader}},
			}}}},
		Steps: []*remotev1.ScenarioStep{startWorkloadStepOf(), awaitWorkloadStepOf()},
		Assertions: []*remotev1.ScenarioAssertion{
			{Kind: &remotev1.ScenarioAssertion_ClientOperation{ClientOperation: &remotev1.ClientOperationAssertion{Operations: []*remotev1.ClientOperationExpectation{
				{Action: ref("send-orders"), Outcome: remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED},
				{Action: ref("send-audit"), Outcome: remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED}}}}},
			{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{answer("latest-audit", 2), answer("earliest-audit", 0), answer("latest-orders", 1)}}}}}}
}

func runMultiTopicOffsetLookups(t *testing.T, key string, defect rb.ConsumerDefect) *remotev1.Run {
	s := connect(t)
	binding := rb.NewConsumerClient(defect).Binding()
	declaration := binding.Declaration("consumer-client", "1.0.0")
	d := multiTopicOffsetLookupDefinition()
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

func TestWorkflowBind_AConsumerAsksTheTopicItIsToldAndEachLookupIsJudgedOnThatTopicsOwnOffset(t *testing.T) {
	if result := runMultiTopicOffsetLookups(t, "bind-multi-topic-offset-lookups", rb.ConsumerHonest); !passed(result) {
		t.Fatalf("a consumer that asks the topic each lookup addresses and names it passes on that topic's offsets: %v", result.GetOutcome())
	}
}

// Negative control: a consumer that asks the primary topic and reports the topic it was asked is failed on the offset it reports.
func TestWorkflowBind_AConsumerThatAsksAnotherTopicThanItReportsIsFailedOnTheOffsetItReports(t *testing.T) {
	result := runMultiTopicOffsetLookups(t, "bind-multi-topic-offset-lookups-primary", rb.ListsThePrimaryTopic)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
}
