// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"strings"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// intervalDefinition is a plan whose one interval is millis of the host's clock: open, a bare wait, close, every action named.
func intervalDefinition(name string, millis uint32) *remotev1.ScenarioDefinition {
	writer := &remotev1.ActorRef{Actor: "writer"}
	open, wait, closeAction := action("open-writer"), action("settle"), action("close-writer")
	open.Kind = &remotev1.ActorAction_Open{Open: writer}
	wait.Kind = &remotev1.ActorAction_WaitInterval{WaitInterval: &remotev1.ActorWaitInterval{DurationMillis: millis}}
	closeAction.Kind = &remotev1.ActorAction_Close{Close: writer}
	d := scenarioDefinition(name)
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors:  []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{open, wait, closeAction}})
	return d
}

// S16: elapsed time is the engine's, never a consumer's claim. A workload the consumer ran itself cannot complete before the intervals of its plan have
// passed on the host's clock, whatever the completion says.
func TestC256_aCompletionOfAWorkloadTheConsumerRanItselfIsRefusedUntilTheIntervalsOfItsPlanHavePassedOnTheHostsClockWhateverItReports(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	start := func(key string, d *remotev1.ScenarioDefinition) string {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-writer"}})
		if err != nil {
			t.Fatalf("creating the run: %v", err)
		}
		id := runIDOf(t, op)
		produce(t, f.awaitPublished(t, id).GetBootstrapServers()[0])
		return id
	}
	report := func(id string) error {
		_, err := f.signal(actorSignal(id, &remotev1.ActorCompletionReport{Completed: []*remotev1.ActionRef{named("open-writer"), named("settle"), named("close-writer")},
			Actors: []*remotev1.ActorObservation{{Actor: "writer"}}}, features...))
		return err
	}

	// a plan that declares a minute: the consumer says it is done at once, which no clock can make true. Refused, and the run is unchanged and still waiting.
	early := start("c255-early", intervalDefinition("c255-early", 60000))
	mustBeRefusedWith(t, report(early), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if f.getRun(t, early).GetState() == remotev1.RunState_RUN_STATE_TERMINAL {
		t.Fatalf("a refused completion changes nothing")
	}
	mustBeRefusedWith(t, report(early), remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.cancelRun(t, early)
	if got := f.awaitTerminal(t, early); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the run that was never completed is cancelled: %v", got.GetOutcome())
	}

	// the same claim, once the declared time has really passed since the workload was activated, is admitted: the obligation is time, not the report
	later := start("c255-later", intervalDefinition("c255-later", 100))
	outwait(110 * time.Millisecond)
	if err := report(later); err != nil {
		t.Fatalf("a completion after the interval is admitted: %v", err)
	}
	if got := f.awaitTerminal(t, later); !isRunPass(got) {
		t.Fatalf("a run whose interval has passed passes: %v", got.GetOutcome())
	}
}

// S16: the host performs a bare wait itself, and measures the intervals a binding performs.
func TestC257_aBareWaitIsPerformedByTheHostAndNeverHandedToTheConsumerAndAnObservationIntervalThatTheConsumerReturnsFromEarlyIsInvalidHoweverItReportsItsElapsedTime(t *testing.T) {
	f := newFixture(t)
	// a wait is the engine's: the consumer declares only the operations of the plan it performs, is invoked for them alone, and the run passes
	waiting := f.createBound(t, "c256-wait", intervalDefinition("c256-wait", 150), boundDeclaration(false, "open", "close"))
	consumer := f.attachBound(t, waiting, 1, "process-1")
	consumer.openAndServe(t, true)
	handed := consumer.serve(t, map[string]int{}, func(*remotev1.BindingInvoke) *remotev1.ActorCompletionReport { return nil })
	var ids []string
	for _, invoke := range handed {
		ids = append(ids, strings.TrimPrefix(invoke.GetInvocationId(), waiting+"/"))
	}
	if strings.Join(ids, " ") != "open-writer close-writer" {
		t.Fatalf("the consumer is invoked for the operations of the plan and never for the wait: %v", ids)
	}
	if got := f.awaitTerminal(t, waiting); !isRunPass(got) {
		t.Fatalf("a bare wait the host performed lets the run pass: %v", got.GetOutcome())
	}

	// an observation interval is the consumer's to perform and the host's to measure: a consumer that says it observed for a minute and returned at once is INVALID
	writer := &remotev1.ActorRef{Actor: "writer"}
	open, queue, quiet, acks, closeAction := action("open-writer"), action("queue"), action("quiet"), action("acks"), action("close-writer")
	open.Kind = &remotev1.ActorAction_Open{Open: writer}
	queue.Kind = &remotev1.ActorAction_QueueProduce{QueueProduce: &remotev1.ActorProduce{Actor: "writer",
		Records: []*remotev1.ActorRecordInput{{Partition: &remotev1.WorkloadPartition{Selector: &remotev1.WorkloadPartition_Fixed{Fixed: 0}}, Value: "a"}}}}
	quiet.Kind = &remotev1.ActorAction_NoAcks{NoAcks: &remotev1.ActorWait{Actor: "writer", TimeoutMillis: 60000}}
	acks.Kind = &remotev1.ActorAction_AwaitAcks{AwaitAcks: &remotev1.ActorWait{Actor: "writer", TimeoutMillis: 5000}}
	closeAction.Kind = &remotev1.ActorAction_Close{Close: writer}
	d := scenarioDefinition("c256-quiet")
	// what the interval and the drained sends must show is the definition's statement, never the request's (S21)
	d.Assertions = append(d.Assertions, &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActionAnswer{ActionAnswer: &remotev1.ActionAnswerAssertion{Answers: []*remotev1.ActionAnswer{
		{Action: named("quiet"), Answer: &remotev1.ActionAnswer_NoCompletion{NoCompletion: &remotev1.ActionOutcomeAnswer{}}},
		{Action: named("acks"), Answer: &remotev1.ActionAnswer_AllAcknowledged{AllAcknowledged: &remotev1.ActionOutcomeAnswer{}}}}}}})
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors:  []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{open, queue, quiet, acks, closeAction}})
	impatient := f.createBound(t, "c256-impatient", d, boundDeclaration(false, "open", "queue_produce", "no_acks", "await_acks", "close"))
	consumer = f.attachBound(t, impatient, 1, "process-1")
	consumer.openAndServe(t, true)
	consumer.serve(t, map[string]int{}, func(invoke *remotev1.BindingInvoke) *remotev1.ActorCompletionReport {
		if invoke.GetRequest().GetNoAcks() == nil {
			return nil
		}
		// the receipt of the quiet interval, with the full minute claimed: the claim is not the obligation
		elapsed, completions := uint64(60000000000), uint32(0)
		return &remotev1.ActorCompletionReport{ControlReceipts: []*remotev1.ActorControlReceipt{{Action: named("quiet"),
			Observation: &remotev1.ActorControlReceipt_Quiet{Quiet: &remotev1.ActorQuietCallbacks{Actor: "writer", ElapsedNanos: &elapsed, Completions: &completions}}}}}
	})
	invalid := f.awaitTerminal(t, impatient)
	hasOutcome(t, invalid, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
	if isRunPass(invalid) || !strings.Contains(invalid.GetOutcome().GetDetail(), "an elapsed-time obligation is measured by the engine") {
		t.Fatalf("an interval cut short is never a pass and says why: %v", invalid.GetOutcome())
	}
}
