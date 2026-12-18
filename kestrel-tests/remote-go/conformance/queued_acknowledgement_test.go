// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// queuedDefinition queues one record to the primary topic and one to second (empty is the primary topic), drains both with one await (the fourth action) and states what
// the await must have shown with statedFor (nil states nothing), over a cluster that declares "t" and "audit".
func queuedDefinition(name, second string, statedFor *remotev1.ActionRef) *remotev1.ScenarioDefinition {
	partition := func(p uint32) *remotev1.WorkloadPartition {
		return &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: p}}
	}
	writer := &remotev1.ActorRef{Actor: "writer"}
	d := scenarioDefinition(name)
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "audit", Partitions: 2})
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_QueueProduce{QueueProduce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{{Partition: partition(0), Value: "a"}}}}},
			{Kind: &remotev1.ActorAction_QueueProduce{QueueProduce: &remotev1.ActorProduce{Actor: "writer", Topic: second, Records: []*remotev1.ActorRecordInput{{Partition: partition(1), Value: "b"}}}}},
			{Kind: &remotev1.ActorAction_AwaitAcks{AwaitAcks: &remotev1.ActorWait{Actor: "writer", TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	if statedFor != nil {
		d.Assertions = []*remotev1.ScenarioAssertion{sendOutcomes(mustAcknowledge, statedFor)}
	}
	return d
}

// #525, S23: the records a queue holds are acknowledged by the receipt of the await that drains them, the one receipt every send has, and the outcome the experiment
// requires of them is the definition's own statement about the await. A queue names its topic like a Produce.
func TestC293_theRecordsAQueueHoldsAreAcknowledgedByTheReceiptOfTheAwaitThatDrainsThemAndAnOmittedPartialOrMisattributedReceiptIsRefusedNeverAPass(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	for _, want := range []string{"scenario.client-operation-receipts.v1", "scenario.topic-addressing.v1"} {
		found := false
		for _, feature := range features {
			found = found || feature == want
		}
		if !found {
			t.Fatalf("the host advertises %s: %v", want, features)
		}
	}
	validate := func(d *remotev1.ScenarioDefinition) error {
		_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
		return err
	}
	// the definition-time refusals: a topic the cluster does not declare, the primary topic under a second spelling, no statement of what the drain must have shown, and a
	// statement about the operation that queued instead of the one that drains
	mustBeRefusedWith(t, validate(queuedDefinition("c293-undeclared", "ghost", ord(4))), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, validate(queuedDefinition("c293-primary", "t", ord(4))), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, validate(queuedDefinition("c293-omitted", "audit", nil)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, validate(queuedDefinition("c293-queue", "audit", ord(2))), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if err := validate(queuedDefinition("c293-stated", "audit", ord(4))); err != nil {
		t.Fatalf("the definition that states what the drain must have shown is accepted: %v", err)
	}

	start := func(key string) string {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: queuedDefinition(key, "audit", ord(4)), Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-writer"}})
		if err != nil {
			t.Fatalf("creating the run: %v", err)
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		return id
	}
	report := func(id string, receipts ...*remotev1.ActorClientOperationReceipt) error {
		_, err := f.signal(actorSignal(id, &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4, 5), Actors: []*remotev1.ActorObservation{{Actor: "writer"}}, OperationReceipts: receipts}, features...))
		return err
	}
	orders, audit := sentOn("t", 0, 0, "a"), sentOn("audit", 1, 0, "b")

	id := start("c293-run")
	// an omitted drain (no receipt at all), a partial one, one with an extra record, and the drain reported for the queue operation, are refused and change nothing
	mustBeRefusedWith(t, report(id), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders, audit, audit)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(2), "writer", orders, audit)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// the audit record acknowledged on the primary topic, the records out of the order they were queued in, the wrong actor, and a duplicate receipt are refused
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders, sentOn("t", 1, 0, "b"))), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", audit, orders)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "other", orders, audit)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders, audit), producedReceipt(ord(4), "writer", orders, audit)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// a record that was never attempted cannot claim the offset it was acknowledged at, and cannot have failed with no error
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders, &remotev1.ActorSentRecord{Topic: "audit", Partition: 1, Offset: audit.Offset, Value: "b", NotAttempted: true})), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, producedReceipt(ord(4), "writer", orders, &remotev1.ActorSentRecord{Topic: "audit", Partition: 1, Value: "b", NotAttempted: true})), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if got := f.getRun(t, id); got.GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
		t.Fatalf("a refused report changes nothing: %v", got)
	}
	// the drain of both topics, each record on its own topic, is admitted and the run passes
	if err := report(id, producedReceipt(ord(4), "writer", orders, audit)); err != nil {
		t.Fatalf("each record reported on the topic it was queued to is admitted: %v", err)
	}
	if got := f.awaitTerminal(t, id); !isRunPass(got) {
		t.Fatalf("a run whose drain reported every record on its own topic passes: %v", got)
	}

	// a record the client saw refused, and one that was never attempted, are honest observations: admitted, and judged by the statement the definition made
	failing := start("c293-failed")
	refused := &remotev1.ActorSentRecord{Topic: "t", Partition: 0, Value: "a", Error: "org.apache.kafka.common.errors.TimeoutException"}
	skipped := &remotev1.ActorSentRecord{Topic: "audit", Partition: 1, Value: "b", Error: "org.apache.kafka.common.errors.TimeoutException", NotAttempted: true}
	if err := report(failing, producedReceipt(ord(4), "writer", refused, skipped)); err != nil {
		t.Fatalf("a failed acknowledgement is an honest observation and is admitted: %v", err)
	}
	if got := f.awaitTerminal(t, failing); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a drain that required the acknowledgement and saw a refusal fails: %v", got.GetOutcome())
	}
}
