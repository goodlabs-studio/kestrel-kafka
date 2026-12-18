// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The extensibility fixture "add a second topic and an independent consumer" over the remote API (#525, S17; algebra fixture 2): an order publisher
// on an unmodified Kafka client is told, by each send of the plan, which topic it addresses, and KESTREL judges the receipt of each send and the log
// of each topic read by its own witness. Nothing in the definition is specific to this experiment: the cluster declares a second topic and the
// second send names it.

func multiTopicDefinition() *remotev1.ScenarioDefinition {
	partition := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	writer := &remotev1.ActorRef{Actor: "writer"}
	ref := func(id string) *remotev1.ActionRef { return &remotev1.ActionRef{Id: id} }
	witness := func(name, topic string) *remotev1.ScenarioStep {
		return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: name, Timing: remotev1.WitnessTiming_WITNESS_TIMING_AFTER_WORKLOAD, Minimum: remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER,
			Query: &remotev1.StateQuery{Kind: &remotev1.StateQuery_Log{Log: &remotev1.LogReadQuery{Partition: &remotev1.TopicPartitionRef{Topic: topic, Partition: 0}, MaxRecords: 10,
				Isolation: remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED}}}}}}
	}
	exactLog := func(name, topic, value string) *remotev1.ScenarioAssertion {
		start, end := int64(0), int64(1)
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ExactLog{ExactLog: &remotev1.ExactLogAssertion{Witness: name,
			Partition: &remotev1.TopicPartitionRef{Topic: topic, Partition: 0}, ExpectedStart: &start, ExpectedEnd: &end,
			Records: []*remotev1.ExpectedLogRecord{{Offset: 0, Value: []byte(value)}}}}}
	}
	return &remotev1.ScenarioDefinition{SchemaVersion: 1, Name: "second-topic-independent-evidence", DeadlineMillis: 120000,
		Cluster: &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "orders", Partitions: 1}, {Name: "audit", Partitions: 1}},
			KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		Workload: &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_ActorPlan{ActorPlan: &remotev1.ActorWorkload{Topic: "orders",
			Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
			Actions: []*remotev1.ActorAction{
				{Id: "open-writer", Kind: &remotev1.ActorAction_Open{Open: writer}},
				{Id: "send-orders", Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{{Partition: partition, Value: "o-1"}}}}},
				{Id: "send-audit", Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Topic: "audit", Records: []*remotev1.ActorRecordInput{{Partition: partition, Value: "a-1"}}}}},
				{Id: "close-writer", Kind: &remotev1.ActorAction_Close{Close: writer}},
			}}}},
		Steps: []*remotev1.ScenarioStep{startWorkloadStepOf(), awaitWorkloadStepOf(), witness("orders-log", "orders"), witness("audit-log", "audit")},
		Assertions: []*remotev1.ScenarioAssertion{
			{Kind: &remotev1.ScenarioAssertion_ClientOperation{ClientOperation: &remotev1.ClientOperationAssertion{Operations: []*remotev1.ClientOperationExpectation{
				{Action: ref("send-orders"), Outcome: remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED},
				{Action: ref("send-audit"), Outcome: remotev1.ClientOperationOutcome_CLIENT_OPERATION_OUTCOME_ACKNOWLEDGED}}}}},
			exactLog("orders-log", "orders", "o-1"), exactLog("audit-log", "audit", "a-1")}}
}

func startWorkloadStepOf() *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_StartWorkload{StartWorkload: &remotev1.StartWorkloadStep{}}}
}

func awaitWorkloadStepOf() *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitWorkload{AwaitWorkload: &remotev1.AwaitWorkloadStep{}}}
}

func TestWorkflowBind_AnOrderPublisherSendsToTheSecondTopicItIsToldToAndEachTopicsEvidenceIsItsOwn(t *testing.T) {
	s := connect(t)
	binding := rb.NewOrderPublisher(false).Binding()
	declaration := binding.Declaration("order-publisher", "1.0.0")
	d := multiTopicDefinition()
	if pre := s.preflightBound(t, d, declaration); pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the registered operations perform the plan: %v", pre)
	}
	run := s.createBound(t, "bind-multi-topic", d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if !passed(result) {
		t.Fatalf("a publisher that sends each record to the topic its action addresses passes on the log of each topic: %v", result.GetOutcome())
	}
	if err := <-ended; err != nil {
		t.Fatalf("the binding was served to its end: %v", err)
	}
}

// Negative control: a publisher that ignores the topic it is told and sends everything to the primary topic reports where it really sent, and the
// receipt of the send that addressed the second topic is not that topic's evidence, so the run is invalid and never a pass.
func TestWorkflowBind_APublisherThatIgnoresTheTopicItIsToldAndSendsToThePrimaryTopicIsInvalidAndNeverAPass(t *testing.T) {
	s := connect(t)
	binding := rb.NewOrderPublisher(false).Binding()
	inner := binding.Operations["produce"]
	binding.Operations["produce"] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		ignored := *call
		ignored.Action = proto.Clone(call.Action).(*remotev1.ActorAction)
		ignored.Action.GetProduce().Topic = ""
		return inner(ctx, &ignored)
	}
	declaration := binding.Declaration("order-publisher", "1.0.0")
	run := s.createBound(t, "bind-multi-topic-ignored", multiTopicDefinition(), declaration)
	_ = s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if passed(result) {
		t.Fatalf("a send reported on another topic than the one it addressed is never a pass: %v", result.GetOutcome())
	}
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}
