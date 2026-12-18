// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W2x, remote ambiguous and lifecycle failures (consolidation design 8.8.1): what a host-driven binding does when the consumer's process
// or connection fails while an operation that may have an effect is outstanding. KESTREL does not claim exactly-once external effects: it never
// repeats an effect that may have happened, it never invents a receipt, and a run whose effect is unknown is never a pass.

// blocking is a product operation that does not answer until it is told to stop: the operation in flight when something fails.
func blocking(binding *bs.Binding, kind string, started chan<- struct{}) {
	operation := binding.Operations[kind]
	once := false
	binding.Operations[kind] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		if !once {
			once = true
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return operation(ctx, call)
	}
}

func TestWorkflowBindX_AProcessLostMidInvocationIsReplacedByAFreshOneAndTheEffectIsAnUnknownOutcomeNeverRepeatedNeverAPass(t *testing.T) {
	s := connect(t)
	d := s.instantiate(t, idempotentProduce)

	// process A is performing an operation when it dies
	a := rb.NewOrderPublisher(true)
	aBinding := a.Binding()
	aCalls := count(aBinding)
	started := make(chan struct{})
	blocking(aBinding, "produce", started)
	run := s.createBound(t, "x-lost-1", d, aBinding.Declaration("order-publisher", "1.0.0"))
	aContext, kill := context.WithCancel(s.ctx)
	aEnded := make(chan error, 1)
	go func() { aEnded <- aBinding.Serve(aContext, s.scenarios, run, bs.NewJournal()) }()
	<-started // acknowledged, and in the middle of the operation
	kill()
	if err := <-aEnded; !errors.Is(err, context.Canceled) {
		t.Fatalf("the process died: %v", err)
	}

	// a fresh process offers to serve the same run: the clients and producer state were process A's, so it is refused and nothing is recovered
	b := rb.NewOrderPublisher(true)
	bBinding := b.Binding()
	bCalls := count(bBinding)
	bEnded := s.serve(s.scenarios, run, bBinding, bs.NewJournal())
	result, events := s.finish(t, run.ID)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if passed(result) || !strings.Contains(result.GetOutcome().GetDetail(), "unknown outcome") {
		t.Fatalf("an effect that may have happened is unknown, and an unknown outcome is never a pass: %v", result.GetOutcome())
	}
	if err := <-bEnded; err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("the replacement is refused and stops: %v", err)
	}
	got := story(run.ID, events)
	if !inOrder(got, []string{"attached@1", "lost@1"}) || contains(got, "reattached@2") || len(filter(got, "unknown:")) != 1 {
		t.Fatalf("the events record the loss, the replacement and the unknown outcome: %v", got)
	}
	if aCalls.total() == 0 {
		t.Fatalf("process A performed what it was invoked with up to the operation that was cut: %v", aCalls.calls)
	}
	if bCalls.total() != 0 {
		t.Fatalf("the operation is never repeated by the replacement: %v", bCalls.calls)
	}
}

func TestWorkflowBindX_AStrangerCannotTakeOverALiveSessionAndTheSessionIsUntouched(t *testing.T) {
	s := connect(t)
	d := s.instantiate(t, idempotentProduce)
	a := rb.NewOrderPublisher(true)
	aBinding := a.Binding()
	started := make(chan struct{})
	blocking(aBinding, "produce", started)
	run := s.createBound(t, "x-fence-1", d, aBinding.Declaration("order-publisher", "1.0.0"))
	aEnded := s.serve(s.scenarios, run, aBinding, bs.NewJournal())
	<-started

	// another process offers to take the live session over: it does not hold the clients, so it is refused, and the live one is not fenced
	b := rb.NewOrderPublisher(true)
	bBinding := b.Binding()
	bCalls := count(bBinding)
	if err := <-s.serve(s.scenarios, run, bBinding, bs.NewJournal()); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("a process that does not hold the session's clients is refused: %v", err)
	}
	if bCalls.total() != 0 {
		t.Fatalf("the stranger performed nothing: %v", bCalls.calls)
	}
	select {
	case err := <-aEnded:
		t.Fatalf("the live session was left alone, yet it ended: %v", err)
	default:
	}
	cancelled, err := s.scenarios.CancelRun(s.ctx, &remotev1.CancelRunRequest{RunId: run.ID})
	if err != nil || cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the run is cancelled through the session that holds it: %v %v", cancelled, err)
	}
	if err := <-aEnded; err != nil {
		t.Fatalf("the live session released: %v", err)
	}
}

func TestWorkflowBindX_ADuplicateDeliveryIsAnsweredFromTheJournalNeverPerformedTwice(t *testing.T) {
	s := connect(t)
	d := s.instantiate(t, idempotentProduce)
	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	calls := count(binding)
	run := s.createBound(t, "x-duplicate-1", d, binding.Declaration("order-publisher", "1.0.0"))
	// the transport delivers every invocation twice
	client := s.through(t, &network{duplicate: func(m *remotev1.BindingHostMessage) bool { return m.GetInvoke() != nil || m.GetOpen() != nil }})
	ended := s.serve(client, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if !passed(result) {
		t.Fatalf("the run passes: %v", result.GetOutcome())
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	for invocation, n := range calls.calls {
		if n != 1 {
			t.Fatalf("a repeated delivery is a request to report, not to do again, but %s was performed %d times", invocation, n)
		}
	}
}

func TestWorkflowBindX_AReceiptThatArrivesAfterTheDecisionIsRecordedLateAndNeverAdmitted(t *testing.T) {
	s := connect(t, "--binding-action-millis", "2000", "--binding-cleanup-millis", "60000", "--binding-heartbeat-millis", "100000")
	d := s.instantiate(t, idempotentProduce)
	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	// a product that finishes its work even when it is told to stop: its receipt comes after the host decided the bound was exceeded
	binding.Operations["produce"] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
		<-ctx.Done()
		return nil, nil
	}
	run := s.createBound(t, "x-late-1", d, binding.Declaration("order-publisher", "1.0.0"))
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, events := s.finish(t, run.ID)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(result.GetOutcome().GetDetail(), "binding exceeded bound") {
		t.Fatalf("the bound is the reason: %v", result.GetOutcome())
	}
	<-ended
	got := story(run.ID, events)
	if len(filter(got, "late:")) != 1 {
		t.Fatalf("a receipt after the decision is recorded as late, once: %v", got)
	}
}

func TestWorkflowBindX_ASessionOfAnEarlierHostInstanceIsRefusedAfterARestart(t *testing.T) {
	first := connect(t)
	d := first.instantiate(t, idempotentProduce)
	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	calls := count(binding)
	run := first.createBound(t, "x-restart-1", d, binding.Declaration("order-publisher", "1.0.0"))

	// the host is restarted: nothing of the earlier instance exists, and a session that names it is refused rather than inferred about
	second := connect(t)
	ended := make(chan error, 1)
	go func() { ended <- binding.Serve(second.ctx, second.scenarios, run, bs.NewJournal()) }()
	select {
	case err := <-ended:
		if err == nil || !strings.Contains(err.Error(), "refused") {
			t.Fatalf("a restarted host refuses the session of its predecessor: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("a refused consumer does not retry forever")
	}
	if calls.total() != 0 {
		t.Fatalf("nothing was performed: %v", calls.calls)
	}
}
