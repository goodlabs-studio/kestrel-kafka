// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// S21 owner review: stating that an answer is observed only does not make its receipt optional. The operation must still be performed and its receipt reported
// for that operation, so a binding that removed the receipt ends the run INVALID, never a pass; the statement says what the experiment requires of the answer
// and never that the operation may be skipped.
func TestC284_anObservedOnlyStatementStillRequiresTheReceiptOfTheOperationAndARunThatRemovedItIsInvalidNeverAPass(t *testing.T) {
	f := newFixture(t)
	partitionZero := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	d := scenarioDefinition("c284")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_ProduceAttempt{ProduceAttempt: &remotev1.ActorProduceAttempt{Actor: "writer", Record: &remotev1.ActorRecordInput{Partition: partitionZero, Value: "a"}, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{
		Answers: []*remotev1.ActionAnswer{{Action: ord(2), Answer: &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "produce_attempt", "close"}, ImplementationName: "attempter", ImplementationVersion: "1.0.0"}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	observed := func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetProduceAttempt() == nil {
			return nil
		}
		return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", ProduceAttempts: []*remotev1.ActorProduceAttemptObservation{{Action: i.GetAction(),
			Topic: "t", Partition: 0, Succeeded: proto.Bool(true)}}}}}
	}
	// the operation is performed and its receipt reported: the statement requires nothing of what it answered
	if passed := run("c284-succeeded", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return observed(i) }); !isRunPass(passed) {
		t.Fatalf("an observed-only operation whose receipt is reported passes: %v", passed.GetOutcome())
	}
	// the receipt removed: the operation was skipped, whatever the statement says
	hasOutcome(t, run("c284-removed", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil }), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

// S21 owner review: the record a recovery that reprocesses the input consumed is the definition's judgment (processed_input), no longer an admission rule. A validly
// attributed receipt that honestly reports another record is a failed claim (FAILED), a receipt that reports no record where one is due is an omitted observation
// (INVALID), and the receipt of the required record passes.
func TestC285_aRecoveryThatReprocessesTheInputIsJudgedByTheRecordItConsumedAndAnotherRecordIsFailedNeverInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c285")
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "in", Partitions: 1})
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{
			{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION, Group: "g", TransactionalId: "txn", InputTopic: "in"},
			{Id: "next", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_GROUP_TRANSACTION, Group: "g", TransactionalId: "txn", InputTopic: "in"}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_BeginTransaction{BeginTransaction: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: &remotev1.ActorResolveTransaction{Actor: "writer", CommitMillis: 30000, RetryCommit: proto.Bool(false)}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_RecoverTransaction{RecoverTransaction: &remotev1.ActorRecoverTransaction{Actor: "next", PriorActor: "writer", Prior: ord(3), Output: "processed", TimeoutMillis: 30000}}},
		}})
	statement := func(answers ...*remotev1.ActionAnswer) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: answers}}}
	}
	begin := &remotev1.ActionAnswer{Action: ord(2), Answer: &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}}
	resolution := &remotev1.ActionAnswer{Action: ord(3), Answer: &remotev1.ActionAnswer_ResolutionAbort{ResolutionAbort: &remotev1.ResolutionAbortAnswer{}}}
	recovery := &remotev1.ActionAnswer{Action: ord(5), Answer: &remotev1.ActionAnswer_ProcessedInput{ProcessedInput: &remotev1.ProcessedInputAnswer{Input: "to-process"}}}
	d.Assertions = []*remotev1.ScenarioAssertion{statement(begin, resolution, recovery)}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "begin_transaction", "resolve_transaction", "recover_transaction", "close"}, ImplementationName: "recoverer", ImplementationVersion: "1.0.0"}

	// a definition whose recovery states no record it must have consumed is refused: omission never means unrestricted
	unstated := scenarioDefinition("c285-unstated")
	unstated.Workload = d.Workload
	unstated.Cluster = d.Cluster
	unstated.Assertions = []*remotev1.ScenarioAssertion{statement(begin, resolution)}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: unstated, RequiredFeatures: withContract(append(f.hostFeatures(t), "scenario.action-answers.v1"))}); err == nil {
		t.Fatalf("a recovery that reprocesses the input and states nothing about it was admitted")
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}

	run := func(key string, report bool, consumed *string) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if i.GetRequest().GetBeginTransaction() != nil {
				return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{beganReceipt(i.GetAction(), "writer", heldIdentity(7, 0), "")}}
			}
			if i.GetRequest().GetResolveTransaction() != nil {
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", TransactionResolutions: []*remotev1.ActorTransactionResolutionObservation{{
					Action: i.GetAction(), Produced: proto.Bool(false), CommitAttempted: proto.Bool(true), Committed: proto.Bool(false), CommitError: "refused", AbortAttempted: proto.Bool(false)}}}}}
			}
			if i.GetRequest().GetRecoverTransaction() != nil && report {
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "next", TransactionRecoveries: []*remotev1.ActorTransactionRecoveryObservation{{
					Action: i.GetAction(), Prior: ord(3), Skipped: proto.Bool(false), Committed: proto.Bool(true), Consumed: consumed}}}}}
			}
			return nil
		})
		return f.awaitTerminal(t, id)
	}
	required, other, empty, blank := "to-process", "another-record", "", "   "
	if passed := run("c285-required", true, &required); !isRunPass(passed) {
		t.Fatalf("a recovery that consumed the required record passes: %v", passed.GetOutcome())
	}
	hasOutcome(t, run("c285-another", true, &other), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	// an empty and a whitespace-only value are observations, and not the required one: failed, never read as an omitted observation
	hasOutcome(t, run("c285-empty", true, &empty), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	hasOutcome(t, run("c285-blank", true, &blank), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	// the receipt without the observation (the field absent), and no receipt at all, are omitted observations
	hasOutcome(t, run("c285-no-observation", true, nil), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c285-unreported", false, nil), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}
