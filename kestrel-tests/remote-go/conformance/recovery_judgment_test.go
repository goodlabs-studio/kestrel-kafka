// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"strings"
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

// S24b: a transactional group client reports the resolution of its transaction at the resolve_transaction invocation itself (no settlement follows it) and the recovery at the
// recover_transaction invocation, and each receipt is admitted as it is reported: a receipt that contradicts the request it answers (a final record that was never asked for, an
// abort that was never asked for) or the branch the recovery takes (a recovery that acts after the original committed, one that is skipped after it did not) is INVALID, never a
// pass, and a recovery that is skipped because the original committed consumed none and holds.
func TestC304_theResolutionAndRecoveryOfAGroupTransactionAreAdmittedAsTheClientReportsThemAndAReceiptThatContradictsTheRequestOrTheBranchIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c304")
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
	observed := func(action uint32) *remotev1.ActionAnswer {
		return &remotev1.ActionAnswer{Action: ord(action), Answer: &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}}
	}
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{
		observed(2), observed(3), {Action: ord(5), Answer: &remotev1.ActionAnswer_ProcessedInput{ProcessedInput: &remotev1.ProcessedInputAnswer{Input: "to-process"}}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "begin_transaction", "resolve_transaction", "recover_transaction", "close"}, ImplementationName: "group-transaction", ImplementationVersion: "1.0.0"}
	// what the client reports: the resolution (whether it committed, and what it claims besides) and the recovery (whether it was skipped)
	type report struct{ committed, produced, abortAttempted, skipped bool }
	run := func(key string, r report) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if i.GetRequest().GetBeginTransaction() != nil {
				return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{beganReceipt(i.GetAction(), "writer", heldIdentity(7, 0), "")}}
			}
			if i.GetRequest().GetResolveTransaction() != nil {
				resolution := &remotev1.ActorTransactionResolutionObservation{Action: i.GetAction(), Produced: proto.Bool(r.produced), CommitAttempted: proto.Bool(true), Committed: proto.Bool(r.committed),
					AbortAttempted: proto.Bool(r.abortAttempted)}
				if !r.committed {
					resolution.CommitError = "refused"
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", TransactionResolutions: []*remotev1.ActorTransactionResolutionObservation{resolution}}}}
			}
			if i.GetRequest().GetRecoverTransaction() != nil {
				recovery := &remotev1.ActorTransactionRecoveryObservation{Action: i.GetAction(), Prior: ord(3), Skipped: proto.Bool(r.skipped), Committed: proto.Bool(!r.skipped)}
				if !r.skipped {
					recovery.Consumed = proto.String("to-process")
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "next", TransactionRecoveries: []*remotev1.ActorTransactionRecoveryObservation{recovery}}}}
			}
			return nil
		})
		return f.awaitTerminal(t, id)
	}
	// the original did not commit and the fresh session acts; the original committed and the recovery is skipped: both pass
	if passed := run("c304-acts", report{}); !isRunPass(passed) {
		t.Fatalf("a recovery that acts after an original that did not commit passes: %v", passed.GetOutcome())
	}
	if passed := run("c304-skipped", report{committed: true, skipped: true}); !isRunPass(passed) {
		t.Fatalf("a recovery that is skipped after an original that committed passes: %v", passed.GetOutcome())
	}
	// a recovery that acts after the original committed, and one that is skipped after it did not, disagree with the resolution they answer
	hasOutcome(t, run("c304-acts-after-commit", report{committed: true}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c304-skipped-after-refusal", report{skipped: true}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// a resolution that reports a final record the request never asked for, or an abort it never asked for, contradicts its request
	hasOutcome(t, run("c304-final-record", report{produced: true}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c304-abort", report{abortAttempted: true}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

// S24d: a transactional producer reports the resolution of its transaction at the settlement that completes it (the commit it attempted and the abort the settlement attempted
// when it could not commit), never where the resolution stands, and the recovery of a producer sends a record of its own and consumes none. Each receipt is admitted as it is
// reported: a resolution reported where it stands, one that claims an abort after it committed or none after it did not, one that denies the final record the request stated, and a
// recovery that reports a value it consumed, is INVALID, never a pass.
func TestC306_theResolutionOfATransactionalProducerIsReportedByItsSettlementAndAReceiptThatContradictsTheRequestOrTheBranchIsInvalid(t *testing.T) {
	f := newFixture(t)
	partitionZero := &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}
	d := scenarioDefinition("c306")
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{
			{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, TransactionalId: "txn"},
			{Id: "next", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, TransactionalId: "txn"}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_BeginTransaction{BeginTransaction: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_ResolveTransaction{ResolveTransaction: &remotev1.ActorResolveTransaction{Actor: "writer", LastRecord: &remotev1.ActorRecordInput{Partition: partitionZero, Value: "last"},
				ProduceMillis: 20000, CommitMillis: 30000, RetryCommit: proto.Bool(false), AbortMillis: 15000}}},
			{Kind: &remotev1.ActorAction_SettleTransaction{SettleTransaction: &remotev1.ActorSettleTransaction{Actor: "writer", Prior: ord(3)}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
			{Kind: &remotev1.ActorAction_RecoverTransaction{RecoverTransaction: &remotev1.ActorRecoverTransaction{Actor: "next", PriorActor: "writer", Prior: ord(3),
				Record: &remotev1.ActorRecordInput{Partition: partitionZero, Value: "again"}, TimeoutMillis: 30000}}},
		}})
	observed := func(action uint32) *remotev1.ActionAnswer {
		return &remotev1.ActionAnswer{Action: ord(action), Answer: &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}}
	}
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{observed(2), observed(3)}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "begin_transaction", "resolve_transaction", "settle_transaction", "recover_transaction", "close"},
		ImplementationName: "producer-transaction", ImplementationVersion: "1.0.0"}
	// what the client reports: the resolution (whether it committed and what it claims besides, and where it reports it) and the recovery (whether it was skipped, and a value it claims to have consumed)
	type report struct {
		committed, abortAttempted, skipped, denyFinalRecord, atResolve, noResolution, consumed bool
	}
	run := func(key string, r report) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		resolution := func(action *remotev1.ActionRef) *remotev1.ActorCompletionReport {
			observation := &remotev1.ActorTransactionResolutionObservation{Action: action, Produced: proto.Bool(!r.denyFinalRecord), CommitAttempted: proto.Bool(true), Committed: proto.Bool(r.committed),
				AbortAttempted: proto.Bool(r.abortAttempted)}
			if !r.committed {
				observation.CommitError = "refused"
			}
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", TransactionResolutions: []*remotev1.ActorTransactionResolutionObservation{observation}}}}
		}
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			switch {
			case i.GetRequest().GetBeginTransaction() != nil:
				return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{beganReceipt(i.GetAction(), "writer", heldIdentity(7, 0), "")}}
			case i.GetRequest().GetResolveTransaction() != nil && r.atResolve:
				return resolution(i.GetAction())
			case i.GetRequest().GetSettleTransaction() != nil && !r.atResolve && !r.noResolution:
				return resolution(i.GetRequest().GetSettleTransaction().GetPrior())
			case i.GetRequest().GetRecoverTransaction() != nil:
				recovery := &remotev1.ActorTransactionRecoveryObservation{Action: i.GetAction(), Prior: ord(3), Skipped: proto.Bool(r.skipped), Committed: proto.Bool(!r.skipped)}
				if r.consumed {
					recovery.Consumed = proto.String("something")
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "next", TransactionRecoveries: []*remotev1.ActorTransactionRecoveryObservation{recovery}}}}
			}
			return nil
		})
		return f.awaitTerminal(t, id)
	}
	// the original committed and the settlement attempted no abort, the recovery is skipped; the original did not commit, the settlement aborted and the fresh producer acts: both pass
	if passed := run("c306-committed", report{committed: true, skipped: true}); !isRunPass(passed) {
		t.Fatalf("a resolution that committed, reported by its settlement with no abort, passes: %v", passed.GetOutcome())
	}
	if passed := run("c306-aborted", report{abortAttempted: true}); !isRunPass(passed) {
		t.Fatalf("a resolution that did not commit, reported by its settlement with the abort it attempted, passes: %v", passed.GetOutcome())
	}
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	// a resolution reported where it stands (it is reported by the settlement that completes it), and none reported at all
	hasOutcome(t, run("c306-at-resolve", report{committed: true, skipped: true, atResolve: true}), invalid)
	hasOutcome(t, run("c306-no-resolution", report{committed: true, skipped: true, noResolution: true}), invalid)
	// an abort claimed after the transaction committed, and no abort after it did not
	hasOutcome(t, run("c306-abort-after-commit", report{committed: true, abortAttempted: true, skipped: true}), invalid)
	hasOutcome(t, run("c306-no-abort", report{}), invalid)
	// a final record the request stated that the resolution denies sending
	hasOutcome(t, run("c306-denied-final-record", report{committed: true, skipped: true, denyFinalRecord: true}), invalid)
	// a recovery that acts after the original committed, one that is skipped after it did not, and one that claims to have consumed a value though it sent a record of its own
	hasOutcome(t, run("c306-acts-after-commit", report{committed: true}), invalid)
	hasOutcome(t, run("c306-skipped-after-abort", report{abortAttempted: true, skipped: true}), invalid)
	hasOutcome(t, run("c306-consumed-a-value", report{abortAttempted: true, consumed: true}), invalid)
}

// S24e: a multi-partition offset commit and fetch may name a topic of the cluster (ActorPartitionedOffsetCommit.topic and ActorPartitionedOffsetFetch.topic, feature
// scenario.topic-addressing.v1; empty is the primary topic), the binding is handed it in the request, and its receipt names the topic it asked (ActorPartitionedOffsetObservation.topic).
// A receipt that names another topic than the request addressed, the primary topic's answer for a request that named the second, and a receipt that names none are INVALID, never a pass.
func TestC307_aPartitionedOffsetRequestThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c307")
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "audit", Partitions: 1})
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "committer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_CLASSIC_GROUP_WIRE, Group: "g"}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "committer"}}},
			{Kind: &remotev1.ActorAction_Checkpoint{Checkpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "ready"}}},
			{Kind: &remotev1.ActorAction_GroupExchange{GroupExchange: &remotev1.ActorGroupExchange{Actor: "committer", Operation: remotev1.ClassicGroupOperation_CLASSIC_GROUP_OPERATION_DISCOVER,
				TimeoutMillis: 30000, CoordinatorWitness: "coordinator-start"}}},
			{Kind: &remotev1.ActorAction_PartitionedOffsetCommit{PartitionedOffsetCommit: &remotev1.ActorPartitionedOffsetCommit{Actor: "committer", TimeoutMillis: 30000, Topic: "audit",
				Offsets: []*remotev1.ActorCommitOffset{{Partition: 0, Offset: 5}}}}},
			{Kind: &remotev1.ActorAction_PartitionedOffsetFetch{PartitionedOffsetFetch: &remotev1.ActorPartitionedOffsetFetch{Actor: "committer", TimeoutMillis: 30000, Partitions: []uint32{0}}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "committer"}}},
		}})
	five := int64(5)
	// the checkpoint is reached while the workload runs: its steps sit between the start and the end of the workload
	last := len(d.Steps) - 1
	d.Steps = append(append(append([]*remotev1.ScenarioStep{}, d.Steps[:last]...), checkpointStep("ready"),
		witnessWhenReached("coordinator-start", topologyQ(nil, []string{"g"}), remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER), resumeStep("ready")), d.Steps[last:]...)
	d.Assertions = []*remotev1.ScenarioAssertion{
		{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{
			{Action: ord(3), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}}}}}},
		{Kind: &remotev1.ScenarioAssertion_PartitionedOffset{PartitionedOffset: &remotev1.PartitionedOffsetAssertion{Actor: "committer", Action: ord(4), Expected: []*remotev1.ActorPartitionOffset{{Partition: 0, Offset: &five}}}}},
		{Kind: &remotev1.ScenarioAssertion_PartitionedOffset{PartitionedOffset: &remotev1.PartitionedOffsetAssertion{Actor: "committer", Action: ord(5), Expected: []*remotev1.ActorPartitionOffset{{Partition: 0, Absent: true}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "group_exchange", "partitioned_offset_commit", "partitioned_offset_fetch", "close"}, ImplementationName: "group-tool", ImplementationVersion: "1.0.0"}
	// what the tool reports as the topic of each receipt: for the commit (which addressed audit) and for the fetch (which addressed the primary topic)
	run := func(key, commitTopic, fetchTopic string) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if i.GetRequest().GetGroupExchange() != nil {
				return &remotev1.ActorCompletionReport{WireResponses: []*remotev1.ActorWireObservation{{Action: i.GetAction(), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_GROUP, ErrorCodes: []int32{0}}}}
			}
			if c := i.GetRequest().GetPartitionedOffsetCommit(); c != nil {
				if c.GetTopic() != "audit" {
					t.Errorf("the commit is handed the topic it addresses, got %q", c.GetTopic())
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "committer", PartitionedOffsets: []*remotev1.ActorPartitionedOffsetObservation{{
					Action: i.GetAction(), Topic: commitTopic, Results: []*remotev1.ActorPartitionOffset{{Partition: 0, Offset: &five}}}}}}}
			}
			if fetch := i.GetRequest().GetPartitionedOffsetFetch(); fetch != nil {
				if fetch.GetTopic() != "" {
					t.Errorf("a fetch that names no topic addresses the primary topic, got %q", fetch.GetTopic())
				}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "committer", PartitionedOffsets: []*remotev1.ActorPartitionedOffsetObservation{{
					Action: i.GetAction(), Topic: fetchTopic, Results: []*remotev1.ActorPartitionOffset{{Partition: 0, Absent: true}}}}}}}
			}
			return nil
		})
		return f.awaitTerminal(t, id)
	}
	if passed := run("c307-named", "audit", "t"); !isRunPass(passed) {
		t.Fatalf("receipts that name the topic each request addressed pass: %v", passed.GetOutcome())
	}
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	hasOutcome(t, run("c307-primary-for-named", "t", "t"), invalid)
	hasOutcome(t, run("c307-other-topic", "other", "t"), invalid)
	hasOutcome(t, run("c307-no-topic", "", "t"), invalid)
	hasOutcome(t, run("c307-named-for-primary", "audit", "audit"), invalid)
}

// S24f: a native offset lookup may name a topic of the cluster (ActorNativeListOffset.topic, feature scenario.topic-addressing.v1; empty is the primary topic), the binding is handed it in
// the request, and its receipt names the topic it asked (ActorListOffsetObservation.topic). A receipt that names another topic than the lookup addressed, the primary topic's answer for a
// lookup that named the second, and a receipt that names none are INVALID, never a pass.
func TestC308_aNativeOffsetLookupThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c308")
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "audit", Partitions: 1})
	minusOne := int64(-1)
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "reader", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_DIRECT_CONSUMER}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_OpenDirectConsumer{OpenDirectConsumer: &remotev1.ActorOpenDirectConsumer{Actor: "reader",
				Partitions: []*remotev1.DirectPartitionPosition{{Partition: 0, Offset: proto.Int64(0)}}, Reset_: remotev1.DirectResetPolicy_DIRECT_RESET_POLICY_EARLIEST}}},
			{Kind: &remotev1.ActorAction_NativeListOffset{NativeListOffset: &remotev1.ActorNativeListOffset{Actor: "reader", Partition: 0, Timestamp: &minusOne, TimeoutMillis: 30000, Topic: "audit"}}},
			{Kind: &remotev1.ActorAction_NativeListOffset{NativeListOffset: &remotev1.ActorNativeListOffset{Actor: "reader", Partition: 0, Timestamp: &minusOne, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "reader"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{
		{Action: ord(2), Answer: &remotev1.ActionAnswer_ListOffset{ListOffset: 0}}, {Action: ord(3), Answer: &remotev1.ActionAnswer_ListOffset{ListOffset: 0}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open_direct_consumer", "native_list_offset", "close"}, ImplementationName: "lister", ImplementationVersion: "1.0.0"}
	// what the tool reports as the topic of each receipt: for the lookup that addressed audit and for the one that addressed the primary topic
	run := func(key, auditTopic, primaryTopic string) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			l := i.GetRequest().GetNativeListOffset()
			if l == nil {
				return nil
			}
			reported := primaryTopic
			if l.GetTopic() == "audit" {
				reported = auditTopic
			} else if l.GetTopic() != "" {
				t.Errorf("a lookup that names no second topic is handed none, got %q", l.GetTopic())
			}
			zero := int64(0)
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "reader", NativeListOffsets: []*remotev1.ActorListOffsetObservation{{
				Action: i.GetAction(), Topic: reported, Partition: 0, Offset: &zero}}}}}
		})
		return f.awaitTerminal(t, id)
	}
	if passed := run("c308-named", "audit", "t"); !isRunPass(passed) {
		t.Fatalf("receipts that name the topic each lookup addressed pass: %v", passed.GetOutcome())
	}
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	hasOutcome(t, run("c308-primary-for-named", "t", "t"), invalid)
	hasOutcome(t, run("c308-other-topic", "other", "t"), invalid)
	hasOutcome(t, run("c308-no-topic", "", "t"), invalid)
	hasOutcome(t, run("c308-named-for-primary", "audit", "audit"), invalid)
}

// S24f: a leader epoch capture may name a topic of the cluster (ActorCaptureLeaderEpoch.topic, feature scenario.topic-addressing.v1; empty is the primary topic), the binding is handed it in the
// request, and its receipt names the topic it asked (ActorLeaderEpochCapture.topic). The epoch lookup that names a capture is of that capture's topic and carries no field of its own. A capture
// that names another topic than the request addressed, the primary topic's capture for a request that named the second, and a capture that names none are INVALID, never a pass.
func TestC309_aLeaderEpochCaptureThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c309")
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "audit", Partitions: 1})
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "probe", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: &remotev1.ActorRef{Actor: "probe"}}},
			{Kind: &remotev1.ActorAction_CaptureLeaderEpoch{CaptureLeaderEpoch: &remotev1.ActorCaptureLeaderEpoch{Actor: "probe", Partition: 0, TimeoutMillis: 30000, Topic: "audit"}}},
			{Kind: &remotev1.ActorAction_CaptureLeaderEpoch{CaptureLeaderEpoch: &remotev1.ActorCaptureLeaderEpoch{Actor: "probe", Partition: 0, TimeoutMillis: 30000}}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "probe", Partition: 0, TimeoutMillis: 30000, RouteTopic: "audit"}}},
			{Kind: &remotev1.ActorAction_EpochEndOffset{EpochEndOffset: &remotev1.ActorEpochEndOffset{Actor: "probe", Partition: 0, TimeoutMillis: 30000, Current: ord(2), Requested: ord(2)}}},
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "probe"}}},
		}})
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{
		{Action: ord(5), Answer: &remotev1.ActionAnswer_EpochEndOffset{EpochEndOffset: 0}}}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "capture_leader_epoch", "wire_connect", "epoch_end_offset", "close"}, ImplementationName: "epoch-reader", ImplementationVersion: "1.0.0"}
	// what the tool reports as the topic of each capture: for the capture that addressed audit and for the one that addressed the primary topic
	run := func(key, auditTopic, primaryTopic string) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			if c := i.GetRequest().GetCaptureLeaderEpoch(); c != nil {
				reported, topicID := primaryTopic, strings.Repeat("2", 32)
				if c.GetTopic() == "audit" {
					reported, topicID = auditTopic, strings.Repeat("1", 32)
				} else if c.GetTopic() != "" {
					t.Errorf("a capture that names no second topic is handed none, got %q", c.GetTopic())
				}
				broker, epoch := int32(0), int32(5)
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "probe", LeaderEpochs: []*remotev1.ActorLeaderEpochCapture{{
					Action: i.GetAction(), Topic: reported, Partition: 0, Broker: &broker, Epoch: &epoch, TopicId: topicID}}}}}
			}
			if i.GetRequest().GetEpochEndOffset() != nil {
				code, epoch, end := int32(0), int32(5), int64(0)
				result := &remotev1.EpochEndOffsetResult{ErrorCode: &code, Epoch: &epoch, EndOffset: &end}
				return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "probe", EpochEndOffsets: []*remotev1.ActorEpochEndOffsetObservation{{
					Action: i.GetAction(), CurrentEpoch: &epoch, RequestedEpoch: &epoch, Selected: result, Direct: result}}}}}
			}
			return nil
		})
		return f.awaitTerminal(t, id)
	}
	if passed := run("c309-named", "audit", "t"); !isRunPass(passed) {
		t.Fatalf("receipts that name the topic each capture addressed pass: %v", passed.GetOutcome())
	}
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	hasOutcome(t, run("c309-primary-for-named", "t", "t"), invalid)
	hasOutcome(t, run("c309-other-topic", "other", "t"), invalid)
	hasOutcome(t, run("c309-no-topic", "", "t"), invalid)
	hasOutcome(t, run("c309-named-for-primary", "audit", "audit"), invalid)
}

// S24g: a keyed Produce may name a topic of the cluster (ActorProduceKeyed.topic, feature scenario.topic-addressing.v1; empty is the primary topic), the binding is handed it in the request, and
// the receipt of the batch names the topic it was sent to (ActorKeyedBatchObservation.topic). A batch that names another topic than the request addressed, the primary topic's batch for a request
// that named the second, and a batch that names none are INVALID, never a pass.
func TestC310_aKeyedProduceThatNamesATopicIsHandedItAndItsReceiptMustNameThatTopicOrTheRunIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c310")
	d.Cluster.Topics = append(d.Cluster.Topics, &remotev1.TopicSpec{Name: "audit", Partitions: 2})
	keyed := func(topic string, limit uint32, keys ...string) *remotev1.ActorAction {
		var records []*remotev1.KeyedInputRecord
		for _, k := range keys {
			records = append(records, &remotev1.KeyedInputRecord{Key: k, Value: k})
		}
		return &remotev1.ActorAction{Kind: &remotev1.ActorAction_ProduceKeyed{ProduceKeyed: &remotev1.ActorProduceKeyed{Actor: "writer", Records: records, BatchSize: uint32(len(keys)), PartitionLimit: limit, TimeoutMillis: 30000, Topic: topic}}}
	}
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_OpenKeyedProducer{OpenKeyedProducer: &remotev1.ActorOpenKeyedProducer{Actor: "writer"}}},
			keyed("audit", 2, "a", "b"),
			keyed("", 1, "c", "d"),
			{Kind: &remotev1.ActorAction_Close{Close: &remotev1.ActorRef{Actor: "writer"}}},
		}})
	// each batch is judged on the complete logs of its own topic: the tool of this test writes nothing, so what it reports is admitted (or refused) as a receipt and then fails to be corroborated
	d.Steps = append(d.Steps, witnessQuery("log-audit-0", logReadQuery("audit", 0), remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED), witnessQuery("log-audit-1", logReadQuery("audit", 1), remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED),
		witnessQuery("log-t-0", logReadQuery("t", 0), remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED))
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{
		{Action: ord(2), Answer: &remotev1.ActionAnswer_KeyedDestinations{KeyedDestinations: &remotev1.KeyedDestinationsAnswer{}}},
		{Action: ord(3), Answer: &remotev1.ActionAnswer_KeyedDestinations{KeyedDestinations: &remotev1.KeyedDestinationsAnswer{}}}}}}},
		{Kind: &remotev1.ScenarioAssertion_KeyedLog{KeyedLog: &remotev1.KeyedLogAssertion{Actor: "writer", Produce: []*remotev1.ActionRef{ord(2)}, Topic: "audit", LogWitnesses: []string{"log-audit-0", "log-audit-1"}}}},
		{Kind: &remotev1.ScenarioAssertion_KeyedLog{KeyedLog: &remotev1.KeyedLogAssertion{Actor: "writer", Produce: []*remotev1.ActionRef{ord(3)}, Topic: "t", LogWitnesses: []string{"log-t-0"}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open_keyed_producer", "produce_keyed", "close"}, ImplementationName: "keyed-writer", ImplementationVersion: "1.0.0"}
	// what the tool reports as the topic of each batch: for the batch that addressed audit and for the one that addressed the primary topic
	run := func(key, auditTopic, primaryTopic string) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			p := i.GetRequest().GetProduceKeyed()
			if p == nil {
				return nil
			}
			reported := primaryTopic
			if p.GetTopic() == "audit" {
				reported = auditTopic
			} else if p.GetTopic() != "" {
				t.Errorf("a batch that names no second topic is handed none, got %q", p.GetTopic())
			}
			batch := &remotev1.ActorKeyedBatchObservation{Action: i.GetAction(), Topic: reported}
			for n, r := range p.GetRecords() {
				offset := int64(n)
				batch.Records = append(batch.Records, &remotev1.KeyedRecordObservation{Partition: 0, Offset: &offset, Key: r.GetKey(), Value: r.GetValue()})
			}
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "writer", KeyedBatches: []*remotev1.ActorKeyedBatchObservation{batch}}}}
		})
		return f.awaitTerminal(t, id)
	}
	// receipts that name the topic each batch addressed are admitted: the run is judged, and a tool that wrote nothing is FAILED on the logs (the Java host test, whose scripted logs are the
	// honest tool's, holds the pass; the equivalence test runs the real consumer applications)
	hasOutcome(t, run("c310-named", "audit", "t"), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	hasOutcome(t, run("c310-primary-for-named", "t", "t"), invalid)
	hasOutcome(t, run("c310-other-topic", "other", "t"), invalid)
	hasOutcome(t, run("c310-no-topic", "", "t"), invalid)
	hasOutcome(t, run("c310-named-for-primary", "audit", "audit"), invalid)
}

// #616: a Fetch addressed by an identity the application finds itself (ActorWirePartitionRead at version 16) is answered by its own receipt (ActorWireFetchObservation): the identity the
// application found and the error the broker answered for the partition, and no extent. The error is judged like any partition read's (here by the exact-wire assertion); the receipt is
// admitted only in that form, so one that carries an extent (which only the Fetch of an identity an exact Metadata reported answers), one that names no identity or the empty one, a second
// Fetch of an actor that names another identity than its first and a Fetch that has no receipt are INVALID, never a pass, and an error other than the stated one is FAILED.
func TestC311_aFetchAddressedByAnIdentityTheApplicationFoundItselfIsAnsweredByAReceiptThatNamesThatIdentityAndCarriesNoExtentOrTheRunIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c311")
	wire := &remotev1.ActorRef{Actor: "wire"}
	fetch := &remotev1.ActorAction_WirePartitionRead{WirePartitionRead: &remotev1.ActorWirePartitionRead{Actor: "wire", Partition: 0, Operation: remotev1.PartitionReadOperation_PARTITION_READ_OPERATION_FETCH, Version: 16,
		CurrentEpoch: proto.Int32(-1), TimeoutMillis: 5000}}
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "wire", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_WIRE}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: wire}},
			{Kind: &remotev1.ActorAction_WireConnect{WireConnect: &remotev1.ActorWireConnect{Actor: "wire", Partition: 0, TimeoutMillis: 5000}}},
			{Kind: &remotev1.ActorAction_WirePartitionRead{WirePartitionRead: fetch.WirePartitionRead}},
			{Kind: &remotev1.ActorAction_WirePartitionRead{WirePartitionRead: fetch.WirePartitionRead}},
			{Kind: &remotev1.ActorAction_Close{Close: wire}},
		}})
	expected := func(n uint32) *remotev1.ActorWireExpectation {
		return &remotev1.ActorWireExpectation{Action: ord(n), Kind: remotev1.ActorWireKind_ACTOR_WIRE_KIND_PARTITION_READ, Match: remotev1.ActorWireMatch_ACTOR_WIRE_MATCH_EXACT, ErrorCodes: []int32{0}}
	}
	d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_ActorWire{ActorWire: &remotev1.ActorWireAssertion{Responses: []*remotev1.ActorWireExpectation{expected(3), expected(4)}}}}}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "wire_connect", "wire_partition_read", "close"}, ImplementationName: "fetching-application", ImplementationVersion: "1.0.0"}
	identity := func(b byte) []byte { return []byte{b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b} }
	// receipt is what the application reports for its n-th Fetch (1 or 2); nil is no receipt
	type receipt func(n int, action *remotev1.ActionRef) *remotev1.ActorWireFetchObservation
	honest := func(n int, action *remotev1.ActionRef) *remotev1.ActorWireFetchObservation {
		code := int32(0)
		return &remotev1.ActorWireFetchObservation{Action: action, Partition: 0, TopicId: identity(0x11), ErrorCode: &code}
	}
	altered := func(edit func(n int, o *remotev1.ActorWireFetchObservation) bool) receipt {
		return func(n int, action *remotev1.ActionRef) *remotev1.ActorWireFetchObservation {
			o := honest(n, action)
			if !edit(n, o) {
				return nil
			}
			return o
		}
	}
	run := func(key string, report receipt) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, false)
		n := 0
		consumer.serve(t, map[string]int{}, func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
			p := i.GetRequest().GetWirePartitionRead()
			if p == nil {
				return nil
			}
			if p.GetTopic() != "" || p.GetVersion() != 16 || p.GetFetchOffset() != 0 || p.GetMetadata() != nil {
				t.Errorf("a Fetch v16 names no topic of its own, no explicit Metadata and no offset: %v", p)
			}
			n++
			o := report(n, i.GetAction())
			if o == nil {
				return nil
			}
			return &remotev1.ActorCompletionReport{Actors: []*remotev1.ActorObservation{{Actor: "wire", WireFetches: []*remotev1.ActorWireFetchObservation{o}}}}
		})
		return f.awaitTerminal(t, id)
	}
	if passed := run("c311-honest", honest); !isRunPass(passed) {
		t.Fatalf("receipts that name the identity the application found and carry no extent pass: %v", passed.GetOutcome())
	}
	invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	hasOutcome(t, run("c311-extent", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool {
		if n == 1 {
			hwm, size := int64(3), uint32(60)
			o.HighWatermark, o.RecordBytes = &hwm, &size
		}
		return true
	})), invalid)
	hasOutcome(t, run("c311-changed-identity", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool {
		if n == 2 {
			o.TopicId = identity(0x22)
		}
		return true
	})), invalid)
	hasOutcome(t, run("c311-no-identity", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool { o.TopicId = nil; return true })), invalid)
	hasOutcome(t, run("c311-empty-identity", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool { o.TopicId = identity(0); return true })), invalid)
	hasOutcome(t, run("c311-no-receipt", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool { return n == 1 })), invalid)
	hasOutcome(t, run("c311-other-error", altered(func(n int, o *remotev1.ActorWireFetchObservation) bool {
		if n == 2 {
			code := int32(6)
			o.ErrorCode = &code
		}
		return true
	})), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
}
