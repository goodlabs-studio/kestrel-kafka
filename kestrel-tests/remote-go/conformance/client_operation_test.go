// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// sentRecord is one record as the client reports it was sent, acknowledged at offset (a negative offset is a failed send with the error text).
func sentRecord(partition uint32, offset int64, key *string, value, failure string) *remotev1.ActorSentRecord {
	record := &remotev1.ActorSentRecord{Topic: "t", Partition: partition, Key: key, Value: value, Error: failure}
	if failure == "" {
		record.Offset = &offset
	}
	return record
}

func producedReceipt(ref *remotev1.ActionRef, actor string, records ...*remotev1.ActorSentRecord) *remotev1.ActorClientOperationReceipt {
	return &remotev1.ActorClientOperationReceipt{Action: ref, Operation: &remotev1.ActorClientOperationReceipt_Produce{Produce: &remotev1.ActorProduceReceipt{Actor: actor, Records: records}}}
}

func seededReceipt(ref *remotev1.ActionRef, record *remotev1.ActorSentRecord) *remotev1.ActorClientOperationReceipt {
	return &remotev1.ActorClientOperationReceipt{Action: ref, Operation: &remotev1.ActorClientOperationReceipt_Seed{Seed: &remotev1.ActorSeedReceipt{Record: record}}}
}

// S13: the operations that send records report what the client did, and an operation with no receipt is skipped, never a pass.
func TestC253_theOperationsThatSendRecordsReportWhatTheClientDidAndAnOperationWithNoReceiptIsSkippedAndNeverAPass(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	key := "k"
	writer := &remotev1.ActorRef{Actor: "writer"}
	partition := func(p uint32) *remotev1.WorkloadPartition {
		return &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: p}}
	}
	d := scenarioDefinition("c253")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{
				{Partition: partition(0), Value: "a", Key: &key}, {Partition: partition(0), Value: "b"}}}}},
			{Kind: &remotev1.ActorAction_SeedRecord{SeedRecord: &remotev1.ActorSeedRecord{Topic: "t", Partition: 0, Value: "seed", TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	start := func(name string, declared []string) (string, error) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: name, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(declared), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-writer"}})
		if err != nil {
			return "", err
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		return id, nil
	}
	complete := func(receipts ...*remotev1.ActorClientOperationReceipt) *remotev1.ActorCompletionReport {
		return &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4), Actors: []*remotev1.ActorObservation{{Actor: "writer"}}, OperationReceipts: receipts}
	}
	report := func(id string, receipts ...*remotev1.ActorClientOperationReceipt) error {
		_, err := f.signal(actorSignal(id, complete(receipts...), features...))
		return err
	}
	a, b, seed := sentRecord(0, 0, &key, "a", ""), sentRecord(0, 1, nil, "b", ""), sentRecord(0, 2, nil, "seed", "")
	produced, seeded := producedReceipt(ord(2), "writer", a, b), seededReceipt(ord(3), seed)

	id, err := start("c253-run", features)
	if err != nil {
		t.Fatal(err)
	}
	// a completion that says only that the operations were performed is a skipped operation: refused, and the run is unchanged
	mustBeRefusedWith(t, report(id), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, produced), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, seeded), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// a receipt that is not for exactly the records the action sent is refused
	other := "other"
	failed := "and yet failed"
	neither := sentRecord(0, 1, nil, "b", "")
	neither.Offset = nil
	both := sentRecord(0, 1, nil, "b", failed)
	offset := int64(1)
	both.Offset = &offset
	wrong := map[string]*remotev1.ActorClientOperationReceipt{
		"a value":              producedReceipt(ord(2), "writer", sentRecord(0, 0, &key, "x", ""), b),
		"a key":                producedReceipt(ord(2), "writer", sentRecord(0, 0, nil, "a", ""), b),
		"an empty key":         producedReceipt(ord(2), "writer", sentRecord(0, 0, &other, "a", ""), b),
		"a partition":          producedReceipt(ord(2), "writer", sentRecord(1, 0, &key, "a", ""), b),
		"a missing record":     producedReceipt(ord(2), "writer", a),
		"another actor":        producedReceipt(ord(2), "intruder", a, b),
		"records out of order": producedReceipt(ord(2), "writer", b, a),
		"neither offset nor error": producedReceipt(ord(2), "writer", a, neither),
		"both offset and error":    producedReceipt(ord(2), "writer", a, both),
	}
	for name, bad := range wrong {
		mustBeRefusedWith(t, report(id, bad, seeded), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		t.Logf("refused %s", name)
	}
	mustBeRefusedWith(t, report(id, produced, seededReceipt(ord(3), sentRecord(1, 2, nil, "seed", ""))), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, produced, seeded, seededReceipt(ord(1), seed)), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// exact receipts are admitted, and the run, which has no other obligation, passes
	if err := report(id, produced, seeded); err != nil {
		t.Fatalf("exact receipts are admitted: %v", err)
	}
	if got := f.awaitTerminal(t, id); !isRunPass(got) {
		t.Fatalf("a run whose operations all reported what they did passes: %v", got)
	}

	// a failed acknowledgement is the client's honest observation: admitted, and judged by the evidence the definition states
	failedRun, err := start("c253-failed-ack", features)
	if err != nil {
		t.Fatal(err)
	}
	if err := report(failedRun, producedReceipt(ord(2), "writer", a, sentRecord(0, 1, nil, "b", "the broker did not answer")), seeded); err != nil {
		t.Fatalf("a failed acknowledgement is an observation, not a malformed report: %v", err)
	}
	if got := f.awaitTerminal(t, failedRun); got.GetState() != remotev1.RunState_RUN_STATE_TERMINAL {
		t.Fatalf("the run ended: %v", got)
	}

	// a client that does not list the feature cannot create the run
	var without []string
	for _, feature := range features {
		if feature != "scenario.client-operation-receipts.v1" {
			without = append(without, feature)
		}
	}
	if _, err := start("c253-undeclared", without); err == nil {
		t.Fatalf("a definition with a Produce needs the feature that carries its receipt")
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	}
}

// S13: the exact Metadata request is handed to a binding as inputs only, and the answer it reports is judged against the expectation the engine kept.
func TestC254_anExactMetadataRequestIsHandedToABindingAsInputsOnlyAndTheAnswerItReportsIsJudgedAgainstWhatTheEngineKeptAndAnOmittedAnswerIsNeverAPass(t *testing.T) {
	f := newFixture(t)
	zero := int32(0)
	probe := &remotev1.ActorRef{Actor: "probe"}
	ask, open, closeProbe := action("ask"), action("open-probe"), action("close-probe")
	open.Kind = &remotev1.ActorAction_Open{Open: probe}
	ask.Kind = &remotev1.ActorAction_WireMetadata{WireMetadata: &remotev1.ActorWireMetadata{Actor: "probe", Topic: "t", Version: 12, ExpectedTopicError: &zero,
		Partitions: []*remotev1.MetadataPartitionExpectation{{Partition: 0, ErrorCode: &zero}}, TimeoutMillis: 5000}}
	closeProbe.Kind = &remotev1.ActorAction_Close{Close: probe}
	d := scenarioDefinition("c254")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t", Actors: []*remotev1.WorkloadActor{{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{open, ask, closeProbe}})
	declaration := func() *remotev1.BindingDeclaration {
		return &remotev1.BindingDeclaration{Operations: []string{"open", "wire_metadata", "close"}, ImplementationName: "metadata-probe", ImplementationVersion: "1.0.0"}
	}
	answer := func(topicError int32, partitions ...uint32) *remotev1.ActorCompletionReport {
		observation := &remotev1.ActorWireMetadataObservation{Action: named("ask"), Topic: "t", TopicError: &topicError, Brokers: []int32{0}}
		for _, p := range partitions {
			code, leader := int32(0), int32(0)
			observation.Partitions = append(observation.Partitions, &remotev1.MetadataPartitionObservation{Partition: p, ErrorCode: &code, Leader: &leader, Replicas: []int32{0}})
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "probe", WireMetadata: []*remotev1.ActorWireMetadataObservation{observation}}}}
	}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration())
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	// told what to ask and never what to expect: the expectation is not on the wire at all, not even that no error is expected
	var handed []*remotev1.ActorWireMetadata
	matching := run("c254-matching", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetWireMetadata() == nil {
			return nil
		}
		handed = append(handed, i.GetRequest().GetWireMetadata())
		return answer(0, 0)
	})
	if !isRunPass(matching) {
		t.Fatalf("an answer that is the one the plan expects passes: %v", matching.GetOutcome())
	}
	if len(handed) != 1 || handed[0].GetTopic() != "t" || handed[0].GetVersion() != 12 || handed[0].ExpectedTopicError != nil || len(handed[0].GetPartitions()) != 0 || len(handed[0].GetAbsentBrokers()) != 0 {
		t.Fatalf("the consumer is handed the inputs of the request and no expectation: %v", handed)
	}
	// the answer is required: a request the engine cannot tell from a skipped one is INVALID
	hasOutcome(t, run("c254-omitted", func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// an answer that differs from what the plan expects is not admitted
	for i, wrong := range []*remotev1.ActorCompletionReport{answer(3), answer(0), answer(0, 0, 1)} {
		wrong := wrong
		hasOutcome(t, run(fmt.Sprintf("c254-differing-%d", i), func(invoke *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if invoke.GetRequest().GetWireMetadata() != nil {
				return wrong
			}
			return nil
		}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	}
}
