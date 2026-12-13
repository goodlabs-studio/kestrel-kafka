// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// sentOn is one record as the client reports it was sent to a topic of its own, acknowledged at an offset.
func sentOn(topic string, partition uint32, offset int64, value string) *remotev1.ActorSentRecord {
	return &remotev1.ActorSentRecord{Topic: topic, Partition: partition, Value: value, Offset: &offset}
}

// multiTopicDefinition is a plan whose second send addresses second (empty is the primary topic), over a cluster that declares "t" and "audit".
func multiTopicDefinition(name, second string) *remotev1.ScenarioDefinition {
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
			{Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{{Partition: partition(0), Value: "a"}}}}},
			{Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Topic: second, Records: []*remotev1.ActorRecordInput{{Partition: partition(1), Value: "b"}}}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{sendOutcomes(mustAcknowledge, ord(2), ord(3))}
	return d
}

// S17: a data-addressing action names its topic, and the receipt of a send is admitted only for the topic the action addressed.
func TestC261_aDataAddressingActionNamesItsTopicAndTheReceiptOfASendIsAdmittedOnlyForTheTopicItAddressedWhileAnUndeclaredTopicOrAnotherSpellingOfThePrimaryIsRefused(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	hasFeature := false
	for _, feature := range features {
		hasFeature = hasFeature || feature == "scenario.topic-addressing.v1"
	}
	if !hasFeature {
		t.Fatalf("the host advertises scenario.topic-addressing.v1: %v", features)
	}
	start := func(name string, d *remotev1.ScenarioDefinition, declared []string) (string, error) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: name, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(declared), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-writer"}})
		if err != nil {
			return "", err
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		return id, nil
	}
	// a topic the cluster does not declare is refused, and so is the primary topic under another spelling: a definition says what it addresses one way
	_, err := start("c261-undeclared", multiTopicDefinition("c261-undeclared", "ghost"), features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = start("c261-primary", multiTopicDefinition("c261-primary", "t"), features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// only a Produce names a topic: a queued Produce stays on the primary topic
	queued := multiTopicDefinition("c261-queued", "")
	produced := queued.GetWorkload().GetActorPlan().GetActions()[2].GetProduce()
	queued.GetWorkload().GetActorPlan().GetActions()[2].Kind = &remotev1.ActorAction_QueueProduce{QueueProduce: &remotev1.ActorProduce{Actor: "writer", Topic: "audit", Records: produced.GetRecords()}}
	_, err = start("c261-queued", queued, features)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	d := multiTopicDefinition("c261", "audit")
	complete := func(first, second *remotev1.ActorSentRecord) *remotev1.ActorCompletionReport {
		return &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4), Actors: []*remotev1.ActorObservation{{Actor: "writer"}},
			OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(ord(2), "writer", first), producedReceipt(ord(3), "writer", second)}}
	}
	id, err := start("c261-run", d, features)
	if err != nil {
		t.Fatal(err)
	}
	report := func(first, second *remotev1.ActorSentRecord) error {
		_, err := f.signal(actorSignal(id, complete(first, second), features...))
		return err
	}
	// the audit send reported as acknowledged on the primary topic is another topic's evidence: refused, and the run is unchanged
	mustBeRefusedWith(t, report(sentOn("t", 0, 0, "a"), sentOn("t", 1, 0, "b")), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// ... and so is the primary send reported on the audit topic
	mustBeRefusedWith(t, report(sentOn("audit", 0, 0, "a"), sentOn("audit", 1, 0, "b")), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// each send reported on its own topic is admitted and the run passes
	if err := report(sentOn("t", 0, 0, "a"), sentOn("audit", 1, 0, "b")); err != nil {
		t.Fatalf("each send reported on the topic it addressed is admitted: %v", err)
	}
	if got := f.awaitTerminal(t, id); !isRunPass(got) {
		t.Fatalf("a run whose sends each reported their own topic passes: %v", got)
	}
	// a client that does not list the feature cannot create the run: a host without it would send to the wrong topic
	var without []string
	for _, feature := range features {
		if feature != "scenario.topic-addressing.v1" {
			without = append(without, feature)
		}
	}
	_, err = start("c261-undeclared-feature", multiTopicDefinition("c261-undeclared-feature", "audit"), without)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
}

// S21 consumer qualification: a poll is handed to a remote binding as a request (when to stop, never what it must return) and the receipt it reports is admitted as
// it is reported, for that poll alone: a receipt for another action is refused and a poll with no receipt is a poll that was skipped.
func TestC277_aRemoteBindingPerformsAPollAndItsReceiptIsAdmittedForThatPollAloneAndNeverAsAnotherPollsOrAsNoneAtAll(t *testing.T) {
	f := newFixture(t)
	partitionZero := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	d := scenarioDefinition("c277")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1},
			{Id: "reader", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "writer", Records: []*remotev1.ActorRecordInput{{Partition: partitionZero, Value: "a"}}}}},
			{Kind: &remotev1.ActorAction_OpenDirectConsumer{OpenDirectConsumer: &remotev1.ActorOpenDirectConsumer{Actor: "reader",
				Partitions: []*remotev1.DirectPartitionPosition{{Partition: 0, Offset: proto.Int64(0)}}, Reset_: remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_EARLIEST}}},
			{Kind: &remotev1.ActorAction_PollRecords{PollRecords: &remotev1.ActorPollRecords{Actor: "reader", StopAfterRecords: 1, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "reader"}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{sendOutcomes(mustAcknowledge, ord(2)), {Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{
		Answers: []*remotev1.ActionAnswer{{Action: ord(4), Answer: &remotev1.ActionAnswer_Polled{Polled: &remotev1.PolledAnswer{Delivery: &remotev1.PolledAnswer_Exact{
			Exact: &remotev1.PolledRecords{Records: []*remotev1.DirectOffsetValue{{Partition: 0, Offset: proto.Int64(0), Value: "a"}}}}}}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce", "close", "open_direct_consumer", "poll_records"}, ImplementationName: "poller", ImplementationVersion: "1.0.0"}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	observed := func(i *remotev1.BindingInvoke, pollFor *remotev1.ActionRef) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() != nil {
			return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(i.GetAction(), "writer", sentOn("t", 0, 0, "a"))}}
		}
		if i.GetRequest().GetPollRecords() == nil {
			return nil
		}
		if pollFor == nil {
			pollFor = i.GetAction()
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "reader", NativePolls: []*remotev1.ActorNativePollObservation{{Action: pollFor,
			Records: []*remotev1.ActorRecordObservation{{Partition: 0, Offset: 0, Value: "a"}}}}}}}
	}
	var stopAfter uint32
	passed := run("c277-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetPollRecords() != nil {
			stopAfter = i.GetRequest().GetPollRecords().GetStopAfterRecords()
		}
		return observed(i, nil)
	})
	if !isRunPass(passed) {
		t.Fatalf("a poll whose receipt is its own passes: %v", passed.GetOutcome())
	}
	if stopAfter != 1 {
		t.Fatalf("the poll is handed as a request that says when to stop: %d", stopAfter)
	}
	// a receipt that answers another action than the poll it was reported for is misattributed: refused, and the run is INVALID
	hasOutcome(t, run("c277-misattributed", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return observed(i, ord(2)) }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// no receipt for the poll is a poll that was skipped, whatever the rest says
	hasOutcome(t, run("c277-skipped", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetPollRecords() != nil {
			return nil
		}
		return observed(i, nil)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

// S21: a remote binding that performs a native Produce attempt is handed the record to send and never what became of it; its outcome is admitted as it is
// reported, for that attempt alone, and an outcome for another action or none at all is Invalid.
func TestC281_aRemoteBindingPerformsANativeProduceAttemptAndItsOutcomeIsAdmittedForThatAttemptAloneAndNeverAsAnotherAttemptsOrAsNoneAtAll(t *testing.T) {
	f := newFixture(t)
	partitionZero := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	d := scenarioDefinition("c281")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_ProduceAttempt{ProduceAttempt: &remotev1.ActorProduceAttempt{Actor: "writer", Record: &remotev1.ActorRecordInput{Partition: partitionZero, Value: "a"}, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{
		Answers: []*remotev1.ActionAnswer{{Action: ord(2), Answer: &remotev1.ActionAnswer_ProduceAttempt{ProduceAttempt: &remotev1.ProduceAttemptAnswer{
			Outcome: remotev1.ProducerAttemptOutcome_PRODUCER_ATTEMPT_OUTCOME_SUCCESS}}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce_attempt", "close"}, ImplementationName: "attempter", ImplementationVersion: "1.0.0"}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	observed := func(i *remotev1.BindingInvoke, outcomeFor *remotev1.ActionRef) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduceAttempt() == nil {
			return nil
		}
		if outcomeFor == nil {
			outcomeFor = i.GetAction()
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", ProduceAttempts: []*remotev1.ActorProduceAttemptObservation{{Action: outcomeFor,
			Topic: "t", Partition: 0, Succeeded: proto.Bool(true)}}}}}
	}
	if passed := run("c281-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return observed(i, nil) }); !isRunPass(passed) {
		t.Fatalf("an attempt whose outcome is its own passes: %v", passed.GetOutcome())
	}
	hasOutcome(t, run("c281-misattributed", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return observed(i, ord(1)) }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c281-skipped", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

// S21: the receipt of a first Fetch readiness and of an ApiVersions probe is admitted as it is reported, for that action alone: one for the other action or none at all is Invalid.
func TestC282_theReceiptOfAFirstFetchReadinessAndOfAnApiVersionProbeIsAdmittedForThatActionAloneAndNeverAsAnotherActionsOrAsNoneAtAll(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c282")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{
			{Id: "reader", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER},
			{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_OpenDirectConsumer{OpenDirectConsumer: &remotev1.ActorOpenDirectConsumer{Actor: "reader",
				Partitions: []*remotev1.DirectPartitionPosition{{Partition: 0, Offset: proto.Int64(0)}}, Reset_: remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_EARLIEST}}},
			{Kind: &remotev1.ActorAction_AwaitDirectFetch{AwaitDirectFetch: &remotev1.ActorWait{Actor: "reader", TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "probe"}}},
			{Kind: &remotev1.ActorAction_ProbeApiVersions{ProbeApiVersions: &remotev1.ActorProbeApiVersions{Actor: "probe", Apis: []uint32{0}, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "probe"}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "reader"}}},
		}})
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "close", "open_direct_consumer", "await_direct_fetch", "probe_api_versions"}, ImplementationName: "readiness", ImplementationVersion: "1.0.0"}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	observed := func(i *remotev1.BindingInvoke, receiptFor *remotev1.ActionRef) *remotev1.ActorCompletionReport {
		named := receiptFor
		if named == nil {
			named = i.GetAction()
		}
		if i.GetRequest().GetAwaitDirectFetch() != nil {
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "reader", FetchStarts: []*remotev1.ActorFetchStartObservation{{Action: named, Written: proto.Bool(true), PollCalls: 1}}}}}
		}
		if i.GetRequest().GetProbeApiVersions() != nil {
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "probe", ApiVersions: []*remotev1.ActorApiVersionsObservation{{Action: named,
				Ranges: []*remotev1.ApiVersionRangeObservation{{Api: 0, Minimum: proto.Int32(0), Maximum: proto.Int32(9)}}}}}}}
		}
		return nil
	}
	if passed := run("c282-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return observed(i, nil) }); !isRunPass(passed) {
		t.Fatalf("receipts that are their own actions' pass: %v", passed.GetOutcome())
	}
	hasOutcome(t, run("c282-fetch-misattributed", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetAwaitDirectFetch() != nil {
			return observed(i, ord(4))
		}
		return observed(i, nil)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c282-probe-misattributed", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProbeApiVersions() != nil {
			return observed(i, ord(2))
		}
		return observed(i, nil)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c282-fetch-skipped", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetAwaitDirectFetch() != nil {
			return nil
		}
		return observed(i, nil)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c282-probe-skipped", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProbeApiVersions() != nil {
			return nil
		}
		return observed(i, nil)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

// S21 consumer qualification: a remote binding is told the configuration of its actors as an in-process binding is, so that it commits for the group the plan
// declares and holds the transactional identity it declares; the message carries configuration and no expectation.
func TestC276_aRemoteBindingIsToldTheConfigurationOfTheActorsItPerformsForAsInputsAndNeverWhatTheExperimentExpects(t *testing.T) {
	f := newFixture(t)
	d := multiTopicDefinition("c276", "audit")
	plan := d.GetWorkload().GetActorPlan()
	plan.Actors = append(plan.Actors,
		&remotev1.WorkloadActor{Id: "committer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE, Group: "billing"},
		&remotev1.WorkloadActor{Id: "ledger", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, MaxInflight: 1, TransactionalId: "billing-txn"})
	for _, other := range []string{"committer", "ledger"} {
		plan.Actions = append(plan.Actions, &remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+1), Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: other}}},
			&remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+2), Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: other}}})
	}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce", "close"}, ImplementationName: "group-client", ImplementationVersion: "1.0.0"}
	id := f.createBound(t, "c276-actors", d, declaration)
	consumer := f.attachBound(t, id, 1, "process-1")
	open := consumer.openAndServe(t, true)
	actors := open.GetActors()
	if len(actors) != 3 || actors[0].GetId() != "writer" || actors[1].GetId() != "committer" || actors[2].GetId() != "ledger" {
		t.Fatalf("the open names the actors of the plan, in the plan's order: %v", actors)
	}
	if actors[0].GetGroup() != "" || actors[1].GetGroup() != "billing" || actors[2].GetTransactionalId() != "billing-txn" {
		t.Fatalf("each actor's configuration is handed as the definition declares it: %v", actors)
	}
	// configuration only: no field of the message states an answer, a record or an offset the experiment expects
	var fields []string
	for i := 0; i < actors[1].ProtoReflect().Descriptor().Fields().Len(); i++ {
		fields = append(fields, string(actors[1].ProtoReflect().Descriptor().Fields().Get(i).Name()))
	}
	if strings.Join(fields, ",") != "id,group,transactional_id,input_topic,instance_id,role,cooperative" {
		t.Fatalf("a configuration message holds no expectation: %v", fields)
	}
	consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil {
			return nil
		}
		record := sentOn("t", 0, 0, "a")
		if i.GetRequest().GetProduce().GetRecords()[0].GetValue() == "b" {
			record = sentOn("audit", 1, 0, "b")
		}
		return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(i.GetAction(), "writer", record)}}
	})
	if run := f.awaitTerminal(t, id); !isRunPass(run) {
		t.Fatalf("a run whose actors are configured passes: %v", run.GetOutcome())
	}
}

// S21 consumer qualification: Open and Close address an actor by id only, so a consumer is told which kind of client the plan declares each actor to be (a
// producer, a member of a consumer group, an exact-wire connection, a directly assigned consumer) and never has to guess it from the operations it will be handed.
func TestC280_aRemoteBindingIsToldWhichKindOfClientEachActorIsSoThatOpenAndCloseNameNothingItMustGuess(t *testing.T) {
	f := newFixture(t)
	d := multiTopicDefinition("c280", "audit")
	plan := d.GetWorkload().GetActorPlan()
	plan.Actors = append(plan.Actors,
		&remotev1.WorkloadActor{Id: "member", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER, Group: "billing"},
		&remotev1.WorkloadActor{Id: "lookup", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE})
	for _, other := range []string{"member", "lookup"} {
		plan.Actions = append(plan.Actions, &remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+1), Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: other}}},
			&remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+2), Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: other}}})
	}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce", "close"}, ImplementationName: "consumer-client", ImplementationVersion: "1.0.0"}
	id := f.createBound(t, "c280-roles", d, declaration)
	consumer := f.attachBound(t, id, 1, "process-1")
	open := consumer.openAndServe(t, true)
	var roles []remotev1.WorkloadActorRole
	for _, a := range open.GetActors() {
		roles = append(roles, a.GetRole())
	}
	want := []remotev1.WorkloadActorRole{remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER,
		remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}
	if len(roles) != len(want) || roles[0] != want[0] || roles[1] != want[1] || roles[2] != want[2] {
		t.Fatalf("each actor is handed the kind of client the definition declares, in the plan's order: %v", roles)
	}
	consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil {
			return nil
		}
		record := sentOn("t", 0, 0, "a")
		if i.GetRequest().GetProduce().GetRecords()[0].GetValue() == "b" {
			record = sentOn("audit", 1, 0, "b")
		}
		return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(i.GetAction(), "writer", record)}}
	})
	if run := f.awaitTerminal(t, id); !isRunPass(run) {
		t.Fatalf("a run whose actors are configured passes: %v", run.GetOutcome())
	}
}

// S21 consumer qualification: a member of a consumer group that rebalances cooperatively gives up only the partitions that move, one that does not gives up every
// partition, so a consumer is told which the plan declares for each member and never has to guess it.
func TestC283_aRemoteBindingIsToldWhetherEachMemberRebalancesCooperativelySoThatItCreatesTheMemberThePlanDeclares(t *testing.T) {
	f := newFixture(t)
	d := multiTopicDefinition("c283", "audit")
	plan := d.GetWorkload().GetActorPlan()
	plan.Actors = append(plan.Actors,
		&remotev1.WorkloadActor{Id: "eager", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER, Group: "billing"},
		&remotev1.WorkloadActor{Id: "cooperative", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CONSUMER, Group: "billing", Cooperative: true})
	for _, other := range []string{"eager", "cooperative"} {
		plan.Actions = append(plan.Actions, &remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+1), Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: other}}},
			&remotev1.ActorAction{Id: fmt.Sprintf("#%d", len(plan.Actions)+2), Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: other}}})
	}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce", "close"}, ImplementationName: "consumer-client", ImplementationVersion: "1.0.0"}
	id := f.createBound(t, "c283-cooperative", d, declaration)
	consumer := f.attachBound(t, id, 1, "process-1")
	open := consumer.openAndServe(t, true)
	var cooperative []bool
	for _, a := range open.GetActors() {
		cooperative = append(cooperative, a.GetCooperative())
	}
	if len(cooperative) != 3 || cooperative[0] || cooperative[1] || !cooperative[2] {
		t.Fatalf("each actor is handed whether the definition declares it cooperative, in the plan's order: %v", cooperative)
	}
	consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil {
			return nil
		}
		record := sentOn("t", 0, 0, "a")
		if i.GetRequest().GetProduce().GetRecords()[0].GetValue() == "b" {
			record = sentOn("audit", 1, 0, "b")
		}
		return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(i.GetAction(), "writer", record)}}
	})
	if run := f.awaitTerminal(t, id); !isRunPass(run) {
		t.Fatalf("a run whose members are configured passes: %v", run.GetOutcome())
	}
}

// S17: a remote binding is handed the topic each send addresses, and what it reports is admitted for that topic alone.
func TestC262_aRemoteBindingIsHandedTheTopicEachSendAddressesAndAReceiptForAnotherTopicOrNoReceiptOfItsOwnIsInvalidNeverAPass(t *testing.T) {
	f := newFixture(t)
	d := multiTopicDefinition("c262", "audit")
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce", "close"}, ImplementationName: "order-publisher", ImplementationVersion: "1.0.0"}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	acknowledge := func(i *remotev1.BindingInvoke, topicOfSecond string) *remotev1.ActorCompletionReport {
		record := sentOn("t", 0, 0, "a")
		if i.GetRequest().GetProduce().GetRecords()[0].GetValue() == "b" {
			record = sentOn(topicOfSecond, 1, 0, "b")
		}
		return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{producedReceipt(i.GetAction(), "writer", record)}}
	}
	// handed what each send addresses, as an input, and the receipt of each topic passes
	var handed []string
	passed := run("c262-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil {
			return nil
		}
		handed = append(handed, i.GetRequest().GetProduce().GetTopic())
		return acknowledge(i, "audit")
	})
	if !isRunPass(passed) {
		t.Fatalf("each send acknowledged on its own topic passes: %v", passed.GetOutcome())
	}
	if len(handed) != 2 || handed[0] != "" || handed[1] != "audit" {
		t.Fatalf("the consumer is handed the topic each send addresses (empty is the primary topic): %q", handed)
	}
	// the second send acknowledged on the primary topic is another topic's evidence: INVALID, never a pass
	hasOutcome(t, run("c262-wrong-topic", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil {
			return nil
		}
		return acknowledge(i, "t")
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// no receipt for the second send is a send that was skipped, whatever the first one's receipt says
	hasOutcome(t, run("c262-missing", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduce() == nil || i.GetRequest().GetProduce().GetTopic() != "" {
			return nil
		}
		return acknowledge(i, "audit")
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}
