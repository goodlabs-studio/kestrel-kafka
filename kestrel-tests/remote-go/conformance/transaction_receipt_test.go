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

// S14: the receipts of the transaction lifecycle. A transaction plan is: open, begin, one Produce, commit, close.

func heldIdentity(producer int64, epoch uint32) *remotev1.ActorHeldIdentity {
	return &remotev1.ActorHeldIdentity{ProducerId: producer, Epoch: epoch}
}

func beganReceipt(ref *remotev1.ActionRef, actor string, identity *remotev1.ActorHeldIdentity, failure string) *remotev1.ActorClientOperationReceipt {
	return &remotev1.ActorClientOperationReceipt{Action: ref, Operation: &remotev1.ActorClientOperationReceipt_Begin{Begin: &remotev1.ActorBeginReceipt{Actor: actor, Identity: identity, Error: failure}}}
}

func endedReceipt(ref *remotev1.ActionRef, actor string, commit bool, identity *remotev1.ActorHeldIdentity, failure string) *remotev1.ActorClientOperationReceipt {
	return &remotev1.ActorClientOperationReceipt{Action: ref, Operation: &remotev1.ActorClientOperationReceipt_End{End: &remotev1.ActorEndReceipt{Actor: actor, Commit: commit, Identity: identity, Error: failure}}}
}

// transactionPlan is open, begin, one Produce, an end that commits, close; named plans carry names, the others the frozen id of their position.
func transactionPlan(named bool) *remotev1.ActorWorkload {
	w := &remotev1.ActorRef{Actor: "w"}
	commit := true
	step := func(id string, kind interface{}) *remotev1.ActorAction {
		a := &remotev1.ActorAction{Id: id}
		if !named {
			a.Id = fmt.Sprintf("#%d", map[string]int{"open-w": 1, "begin": 2, "send": 3, "end": 4, "close-w": 5}[id])
		}
		switch k := kind.(type) {
		case *remotev1.ActorAction_Open:
			a.Kind = k
		case *remotev1.ActorAction_BeginTransaction:
			a.Kind = k
		case *remotev1.ActorAction_Produce:
			a.Kind = k
		case *remotev1.ActorAction_EndTransaction:
			a.Kind = k
		case *remotev1.ActorAction_Close:
			a.Kind = k
		}
		return a
	}
	return &remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "w", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_TRANSACTIONAL_PRODUCER, TransactionalId: "tx-s14"}},
		Actions: []*remotev1.ActorAction{
			step("open-w", &remotev1.ActorAction_Open{Open: w}),
			step("begin", &remotev1.ActorAction_BeginTransaction{BeginTransaction: w}),
			step("send", &remotev1.ActorAction_Produce{Produce: &remotev1.ActorProduce{Actor: "w", TimeoutMillis: 5000, Records: []*remotev1.ActorRecordInput{
				{Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}, Value: "a"}}}}),
			step("end", &remotev1.ActorAction_EndTransaction{EndTransaction: &remotev1.ActorEndTransaction{Actor: "w", Commit: &commit, TimeoutMillis: 5000}}),
			step("close-w", &remotev1.ActorAction_Close{Close: w}),
		}}
}

func txRef(byName bool, ordinal uint32, id string) *remotev1.ActionRef {
	if byName {
		return named(id)
	}
	return ord(ordinal)
}

// transactionOutcomes states what the plan's begin, send and end must have done.
func transactionOutcomes(isNamed bool, begin, end remotev1.ClientOperationOutcome) *remotev1.ScenarioAssertion {
	return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ClientOperation{ClientOperation: &remotev1.ClientOperationAssertion{Operations: []*remotev1.ClientOperationExpectation{
		{Action: txRef(isNamed, 2, "begin"), Outcome: begin},
		{Action: txRef(isNamed, 3, "send"), Outcome: mustAcknowledge},
		{Action: txRef(isNamed, 4, "end"), Outcome: end},
	}}}}
}

func sendReceipt(ref *remotev1.ActionRef) *remotev1.ActorClientOperationReceipt {
	return producedReceipt(ref, "w", sentRecord(0, 0, nil, "a", ""))
}

func TestC258_theOperationsThatMoveATransactionReportTheTransitionTheClientMadeAndAnOperationWithNoReceiptOrAReceiptThatContradictsThePlanIsRefusedAndNeverAPass(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	d := scenarioDefinition("c258")
	d.Workload = actorPlan(transactionPlan(false))
	d.Assertions = []*remotev1.ScenarioAssertion{transactionOutcomes(false, mustAcknowledge, mustAcknowledge)}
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
	report := func(id string, receipts ...*remotev1.ActorClientOperationReceipt) error {
		complete := &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4, 5), Actors: []*remotev1.ActorObservation{{Actor: "w"}}, OperationReceipts: receipts}
		_, err := f.signal(actorSignal(id, complete, features...))
		return err
	}
	began, ended, send := beganReceipt(ord(2), "w", heldIdentity(7, 0), ""), endedReceipt(ord(4), "w", true, heldIdentity(7, 0), ""), sendReceipt(ord(3))

	id, err := start("c258-run", features)
	if err != nil {
		t.Fatal(err)
	}
	// a completion that says only that the operations were performed, or omits the begin or the end, is a skipped operation: refused and the run unchanged
	mustBeRefusedWith(t, report(id), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, send, ended), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	mustBeRefusedWith(t, report(id, began, send), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// a receipt that is not for the operation it answers, or contradicts the order or the identity of its client, is refused
	wrong := map[string][]*remotev1.ActorClientOperationReceipt{
		"another actor":               {beganReceipt(ord(2), "intruder", heldIdentity(7, 0), ""), send, ended},
		"the other resolution":        {began, send, endedReceipt(ord(4), "w", false, heldIdentity(7, 0), "")},
		"an end after a failed begin": {beganReceipt(ord(2), "w", nil, "the producer was fenced"), send, ended},
		"another producer":            {began, send, endedReceipt(ord(4), "w", true, heldIdentity(8, 0), "")},
		"an epoch that went back":     {beganReceipt(ord(2), "w", heldIdentity(7, 3), ""), send, endedReceipt(ord(4), "w", true, heldIdentity(7, 2), "")},
		"a failure with an identity":  {beganReceipt(ord(2), "w", heldIdentity(7, 0), "the producer was fenced"), send, ended},
	}
	for name, receipts := range wrong {
		mustBeRefusedWith(t, report(id, receipts...), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
		t.Logf("refused %s", name)
	}
	// the exact transitions are admitted and the run passes
	if err := report(id, began, send, ended); err != nil {
		t.Fatalf("exact receipts are admitted: %v", err)
	}
	if got := f.awaitTerminal(t, id); !isRunPass(got) {
		t.Fatalf("a run whose operations all reported what they did passes: %v", got)
	}
	// a client that exposes no identity reports none
	unexposed, err := start("c258-unexposed", features)
	if err != nil {
		t.Fatal(err)
	}
	if err := report(unexposed, beganReceipt(ord(2), "w", nil, ""), send, endedReceipt(ord(4), "w", true, nil, "")); err != nil {
		t.Fatalf("an identity is optional: %v", err)
	}
	if got := f.awaitTerminal(t, unexposed); !isRunPass(got) {
		t.Fatalf("a client that exposes no identity passes when its transitions completed: %v", got)
	}
	// a commit the client saw refused is an honest observation: admitted, and judged by the definition (it required completion)
	refused, err := start("c258-refused", features)
	if err != nil {
		t.Fatal(err)
	}
	if err := report(refused, began, send, endedReceipt(ord(4), "w", true, nil, "the transaction coordinator was not available")); err != nil {
		t.Fatalf("a failed transition is an observation, not a malformed report: %v", err)
	}
	hasOutcome(t, f.awaitTerminal(t, refused), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	// a client that does not list the feature cannot create the run
	var without []string
	for _, feature := range features {
		if feature != "scenario.transaction-receipts.v1" {
			without = append(without, feature)
		}
	}
	if _, err := start("c258-undeclared", without); err == nil {
		t.Fatalf("a definition that moves a transaction needs the feature that carries its receipt")
	} else {
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	}
}

func TestC259_aDefinitionStatesWhatEachTransactionOperationMustHaveDoneAndTheEngineJudgesTheReceiptAgainstItAndADefinitionThatDoesNotIsRefused(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	definition := func(name string, assertions ...*remotev1.ScenarioAssertion) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Workload = actorPlan(transactionPlan(false))
		d.Assertions = assertions
		return d
	}
	create := func(key string, d *remotev1.ScenarioDefinition) (string, error) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-writer"}})
		if err != nil {
			return "", err
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		return id, nil
	}
	// a definition that moves a transaction but does not say what each transaction operation must have done, or says it for an action that moves nothing, is refused
	_, err := create("c259-unstated", definition("c259-unstated"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = create("c259-sends-only", definition("c259-sends-only", sendOutcomes(mustAcknowledge, ord(3))))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = create("c259-names-an-open", definition("c259-names-an-open", sendOutcomes(mustAcknowledge, ord(1), ord(2), ord(3), ord(4))))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	began, send := beganReceipt(ord(2), "w", heldIdentity(7, 0), ""), sendReceipt(ord(3))
	completed, refused := endedReceipt(ord(4), "w", true, heldIdentity(7, 0), ""), endedReceipt(ord(4), "w", true, nil, "the transaction coordinator was not available")
	cases := []struct {
		name  string
		end   remotev1.ClientOperationOutcome
		ended *remotev1.ActorClientOperationReceipt
		want  remotev1.RunOutcomeKind
	}{
		{"completed-as-required", mustAcknowledge, completed, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED},
		{"refused-where-completion-was-required", mustAcknowledge, refused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED},
		{"refused-as-expected", mustFail, refused, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED},
		{"completed-where-refusal-was-expected", mustFail, completed, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED},
	}
	for _, c := range cases {
		id, err := create("c259-"+c.name, definition("c259-"+c.name, transactionOutcomes(false, mustAcknowledge, c.end)))
		if err != nil {
			t.Fatal(err)
		}
		complete := &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3, 4, 5), Actors: []*remotev1.ActorObservation{{Actor: "w"}},
			OperationReceipts: []*remotev1.ActorClientOperationReceipt{began, send, c.ended}}
		if _, err := f.signal(actorSignal(id, complete, features...)); err != nil {
			t.Fatalf("a transition that is the one the action made is admitted whatever became of it: %v", err)
		}
		hasOutcome(t, f.awaitTerminal(t, id), c.want)
		t.Logf("%s", c.name)
	}
}

func TestC260_theOperationsThatMoveATransactionAreHandedToABindingAsInputsOnlyAndTheTransitionItReportsIsAdmittedOneActionAtATimeAndAnOmittedOrContradictingReceiptIsInvalid(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c260")
	d.Workload = actorPlan(transactionPlan(true))
	d.Assertions = []*remotev1.ScenarioAssertion{transactionOutcomes(true, mustAcknowledge, mustAcknowledge)}
	declaration := &remotev1.BindingDeclaration{Operations: []string{"open", "begin_transaction", "produce", "end_transaction", "close"},
		ImplementationName: "order-publisher", ImplementationVersion: "1.0.0"}
	only := func(r *remotev1.ActorClientOperationReceipt) *remotev1.ActorCompletionReport {
		return &remotev1.ActorCompletionReport{OperationReceipts: []*remotev1.ActorClientOperationReceipt{r}}
	}
	honest := func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		switch {
		case i.GetRequest().GetBeginTransaction() != nil:
			return only(beganReceipt(named("begin"), "w", heldIdentity(7, 0), ""))
		case i.GetRequest().GetProduce() != nil:
			return only(sendReceipt(named("send")))
		case i.GetRequest().GetEndTransaction() != nil:
			return only(endedReceipt(named("end"), "w", i.GetRequest().GetEndTransaction().GetCommit(), heldIdentity(7, 1), ""))
		}
		return nil
	}
	run := func(key string, observe func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport) *remotev1.Run {
		id := f.createBound(t, key, d, declaration)
		consumer := f.attachBound(t, id, 1, "process-1")
		consumer.openAndServe(t, true)
		consumer.serve(t, map[string]int{}, observe)
		return f.awaitTerminal(t, id)
	}
	// handed the inputs of each transaction operation: the actor and the resolution it is to perform
	var begins, ends []string
	passed := run("c260-honest", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if b := i.GetRequest().GetBeginTransaction(); b != nil {
			begins = append(begins, b.GetActor())
		}
		if e := i.GetRequest().GetEndTransaction(); e != nil {
			ends = append(ends, fmt.Sprintf("%s:%v", e.GetActor(), e.GetCommit()))
		}
		return honest(i)
	})
	if !isRunPass(passed) {
		t.Fatalf("transitions that are the ones the plan names pass: %v", passed.GetOutcome())
	}
	if len(begins) != 1 || begins[0] != "w" || len(ends) != 1 || ends[0] != "w:true" {
		t.Fatalf("the consumer is handed the inputs of each transaction operation: %v %v", begins, ends)
	}
	// a begin it never reported, or a commit reported as an abort, is not the transition of the plan: INVALID, never a pass
	hasOutcome(t, run("c260-omitted", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetBeginTransaction() != nil {
			return nil
		}
		return honest(i)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	hasOutcome(t, run("c260-other-resolution", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetEndTransaction() != nil {
			return only(endedReceipt(named("end"), "w", false, heldIdentity(7, 1), ""))
		}
		return honest(i)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	// a commit the client saw refused is admitted and judged: the definition requires it to complete, so the run is FAILED
	hasOutcome(t, run("c260-refused", func(i *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if i.GetRequest().GetEndTransaction() != nil {
			return only(endedReceipt(named("end"), "w", true, nil, "the transaction coordinator was not available"))
		}
		return honest(i)
	}), remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
}
