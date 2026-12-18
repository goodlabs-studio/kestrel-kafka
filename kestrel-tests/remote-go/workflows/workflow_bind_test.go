// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W2r, "bind my own implementation", remote and host-driven (consolidation design 8.9; features scenario.binding-session.v1). A small
// real product, an order publisher on an unmodified Kafka client, registers the operations it can perform. KESTREL selects the experiment,
// sequences it, injects the fault and judges the broker's own evidence; the product is invoked one operation at a time, is told only the
// inputs of each, and says what it actually observed. It reads no experiment, no checkpoint, no expected record and sends no final signal.

var (
	// What the order publisher can perform and passes: experiments the host selects, none of which the binding knows by name.
	idempotentProduce = reference{"produce.before-apply-disconnect-idempotent", "5"}
	heldHead          = reference{"produce.held-head-pipeline", "7"}
	// The typed successors of the first catalogue's phase recipes (#525, S7c): the recipe a consumer once drove phase by phase is bound like any other.
	lostAcknowledgement = reference{"produce.after-apply-response-loss-retry", "11"}
	leaderMoveRetry     = reference{"produce.leader-move-retry", "5"}
	metadataIsolation   = reference{"metadata.late-topic-isolation", "3"}
	durability           = reference{"produce.acknowledged-durability", "3"}
	roundTrip            = reference{"metadata.produce-fetch-roundtrip", "5"}
	triggeredLeader      = reference{"produce.request-triggered-leader-move", "3"}
	appliedTimeout       = reference{"produce.after-apply-timeout-retry", "5"}
	offsetCommitRetry    = reference{"consumer.offset-commit-after-apply-timeout", "9"}
	offsetCommitMove     = reference{"consumer.offset-commit-after-apply-timeout", "10"}
	coordinatorDiscovery = reference{"consumer.find-group-coordinator", "3"}
	partialOffsetCommit  = reference{"consumer.partial-offset-commit", "4"}
	// the read, poll and commit families performed by a team's consumer application (consumer-bound qualification, S21)
	directRetention      = reference{"fetch.retention-reset-policy", "5"}
	groupMemberLifecycle = reference{"consumer.native-classic-lifecycle", "3"}
	replicaShortfall     = reference{"produce.after-append-replica-shortfall", "7"}
	duplicateSequence    = reference{"produce.duplicate-sequence-relay", "5"}
	// a stale and a future leader epoch on an exact name-addressed Fetch and ListOffsets
	fencedEpoch = reference{"fetch.fenced-epoch-relay", "6"}
	futureEpoch = reference{"fetch.future-epoch-relay", "6"}
	// the native administration client
	deleteTopics = reference{"admin.multi-resource-delete-topics", "2"}
	expandTopic  = reference{"admin.expand-alter-topic", "2"}
	// two members of one consumer group
	cooperativeChurn = reference{"consumer.cooperative-member-churn", "4"}
	memberLeave      = reference{"consumer.explicit-member-leave", "3"}
	// a transactional group client: consumes a record of its input, writes what it made of it and commits both in one transaction (S24b)
	groupTransaction = reference{"transaction.group-coordinator-move-atomicity", "9"}
	// a transactional producer: begins, sends inside the transaction, resolves with budgets, settles and is recovered by a fresh producer (S24d)
	leaderCrashAtomicity       = reference{"transaction.leader-crash-atomicity", "9"}
	coordinatorRestartAtomic   = reference{"transaction.coordinator-restart-atomicity", "7"}
	coordinatorRestartAbort    = reference{"transaction.coordinator-restart-abort", "6"}
	unknownProducerTransaction = reference{"transaction.unknown-producer-recovery", "6"}
	// a classic transactional writer that speaks the transaction protocol itself
	txnContinuity = reference{"transaction.wire-commit-abort-continuity", "5"}
	txnRepeatedAbort = reference{"transaction.wire-repeated-abort", "5"}
	txnCompeting = reference{"transaction.wire-competing-sockets", "5"}
	txnReinit = reference{"transaction.wire-unknown-producer-reinit", "5"}
	txnWrongEpoch = reference{"transaction.wire-wrong-epoch-recovery", "5"}
	txnFencedEnd = reference{"transaction.wire-fenced-end-relay", "5"}
	unknownProducer     = reference{"produce.unknown-producer-recovery", "2"}
	leaderMove          = reference{"produce.existing-client-leader-move", "4"}
	// An experiment that demands what the product does not do: it is idempotent, and this one asks for a producer that is not.
	plainProduce = reference{"produce.before-apply-disconnect-plain", "4"}
)

func TestWorkflowBind_HostDrivenSession(t *testing.T) {
	s := connect(t)
	for i, experiment := range []reference{idempotentProduce, heldHead, unknownProducer, leaderMove} {
		publisher := rb.NewOrderPublisher(true)
		binding := publisher.Binding()
		calls := count(binding)
		// --8<-- [start:bind-remote]
		declaration := binding.Declaration("order-publisher", "1.0.0")
		d := s.instantiate(t, experiment) // the host selects the experiment; the binding never learns which one it is
		if pre := s.preflightBound(t, d, declaration); pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
			t.Fatalf("%s: the registered operations perform the plan: %v", experiment.id, pre)
		}
		run := s.createBound(t, "bind-"+string(rune('a'+i)), d, declaration)
		ended := s.serve(s.scenarios, run, binding, bs.NewJournal()) // serve the session; the verdict is the run's
		result, events := s.finish(t, run.ID)
		// --8<-- [end:bind-remote]
		if !passed(result) {
			t.Fatalf("%s: a correct implementation passes on the broker's own evidence: %v", experiment.id, result.GetOutcome())
		}
		if result.GetEvidence() == nil {
			t.Fatalf("%s: the verdict rests on a judged complete trace", experiment.id)
		}
		if err := <-ended; err != nil {
			t.Fatalf("%s: the binding was served to its end: %v", experiment.id, err)
		}
		if worst, n := calls.most(); n != 1 {
			t.Fatalf("%s: every invocation is performed exactly once, but %s was performed %d times", experiment.id, worst, n)
		}
		if !inOrder(story(run.ID, events), []string{"attached@1", "sent:open#1"}) {
			t.Fatalf("%s: the run records the session: %v", experiment.id, story(run.ID, events))
		}
		if result.GetExecution().GetBinding().GetImplementationName() != "order-publisher" {
			t.Fatalf("%s: the provenance names the implementation as it named itself: %v", experiment.id, result.GetExecution())
		}
	}
}

func TestWorkflowBind_ADefectiveImplementationFailsOnKestrelsWitnessesNotOnItsOwnWord(t *testing.T) {
	s := connect(t)
	// the same product, defective: no idempotence, no retries, the failure swallowed. The experiment is the same one that a resilient product passes.
	defective := rb.NewOrderPublisher(false)
	binding := defective.Binding()
	declaration := binding.Declaration("order-publisher", "0.9.0-defective")
	d := s.instantiate(t, idempotentProduce)
	run := s.createBound(t, "bind-defective", d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	failed := false
	for _, a := range result.GetOutcome().GetAssertions() {
		failed = failed || !a.GetPassed()
	}
	if !failed || passed(result) {
		t.Fatalf("a defective implementation fails an assertion on the broker's evidence, and is never a pass: %v", result.GetOutcome())
	}
	if err := <-ended; err != nil {
		t.Fatalf("a failing run is still served to its release: %v", err)
	}

	// an experiment that demands what the product does not do fails it the same way
	demanding := rb.NewOrderPublisher(true)
	demandingBinding := demanding.Binding()
	plain := s.instantiate(t, plainProduce)
	plainRun := s.createBound(t, "bind-demanding", plain, demandingBinding.Declaration("order-publisher", "1.0.0"))
	plainEnded := s.serve(s.scenarios, plainRun, demandingBinding, bs.NewJournal())
	plainResult, _ := s.finish(t, plainRun.ID)
	outcomeIs(t, plainResult, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	<-plainEnded
}

const progressCheck = "the application recorded its progress when it flushed, before the pause"

// derivedWithTheFlush is the consumer's own experiment: the catalogue recipe plus a product action at the pause "baseline", and the obligation that
// judges the action's EFFECT: the product records how far it had published as the committed offset of its own group, which a KESTREL witness reads
// at the pause. The receipt the product returns is only a claim; this is what it did, and it is not a property of the log the experiment writes.
func (s *session) derivedWithTheFlush(t *testing.T) *remotev1.ScenarioDefinition {
	t.Helper()
	entry, err := remotev1.NewCatalogueClient(s.conn).InstantiateScenario(s.ctx, &remotev1.InstantiateScenarioRequest{Id: idempotentProduce.id,
		Revision: idempotentProduce.revision, Arguments: map[string]string{"topic": "orders"}, RequiredFeatures: s.features(t)})
	if err != nil {
		t.Fatal(err)
	}
	partition := &remotev1.TopicPartitionRef{Topic: "orders", Partition: 0}
	one := uint64(1)
	witness := &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_Witness{Witness: &remotev1.WitnessStep{Name: "application-check", Timing: remotev1.WitnessTiming_WITNESS_TIMING_WHEN_REACHED,
		Minimum: remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER,
		Query:   &remotev1.StateQuery{Kind: &remotev1.StateQuery_CommittedOffsets{CommittedOffsets: &remotev1.CommittedOffsetsQuery{Group: rb.ProgressGroup, Partitions: []*remotev1.TopicPartitionRef{partition}}}}}}}
	obligation := &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_StateInvariant{StateInvariant: &remotev1.StateInvariantAssertion{Name: progressCheck,
		Invariants: []*remotev1.StateInvariantSpec{{Kind: &remotev1.StateInvariantSpec_CommittedOffset{CommittedOffset: &remotev1.CommittedOffsetInvariant{
			Witness: "application-check", Partition: partition, Comparison: remotev1.StateComparison_STATE_COMPARISON_EXACTLY, Value: &one}}}}}}}
	derived, err := s.scenarios.ComposeScenario(s.ctx, &remotev1.ComposeScenarioRequest{Base: entry.GetDefinition(), RequiredFeatures: s.features(t),
		Derive: &remotev1.DeriveScenario{Name: "order-publisher-flush-recovery", RestateAllAssertions: true, Assertions: []*remotev1.ScenarioAssertion{obligation},
			Checkpoints: []*remotev1.CheckpointExtension{{Checkpoint: "baseline", DeclareIntervention: true, BeforeResume: []*remotev1.ScenarioStep{witness}}}}})
	if err != nil {
		t.Fatalf("deriving: %v", err)
	}
	return derived.GetDefinition()
}

func TestWorkflowBind_AnInterventionIsInvokedOnceAtAPauseTheConsumerChoseItForAndItsEffectIsWhatIsJudged(t *testing.T) {
	s := connect(t)
	derived := s.derivedWithTheFlush(t)
	flush := &remotev1.InterventionBinding{Checkpoint: "baseline", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: rb.FlushCache}

	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	calls := count(binding)
	declaration := binding.Declaration("order-publisher", "1.0.0", flush)
	// a declaration that registers no product action cannot act at the pause the definition declares: unsupported, before anything exists
	if answer := s.preflightBound(t, derived, binding.Declaration("order-publisher", "1.0.0")); answer.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED {
		t.Fatalf("a checkpoint nothing registered can act at is unsupported: %v", answer)
	}
	if answer := s.preflightBound(t, derived, declaration); answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the explicit choice is established: %v", answer)
	}
	run := s.createBound(t, "bind-intervene", derived, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, events := s.finish(t, run.ID)
	if !passed(result) {
		t.Fatalf("the derived experiment passes, the product's effect witnessed: %v", result.GetOutcome())
	}
	judged := false
	for _, a := range result.GetOutcome().GetAssertions() {
		judged = judged || a.GetName() == progressCheck && a.GetPassed()
	}
	if !judged {
		t.Fatalf("the effect of the intervention is judged on the witness, not on the receipt: %v", result.GetOutcome())
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if n := calls.calls[run.ID+"/"+rb.FlushCache]; n != 1 {
		t.Fatalf("the product action is performed exactly once, with the run's identity: %d (%v)", n, calls.calls)
	}
	if !inOrder(story(run.ID, events), []string{"intervention:baseline", "arrived:baseline", "resumed:baseline"}) {
		t.Fatalf("the receipt is recorded before the pause is reached and the pause is resumed after: %v", story(run.ID, events))
	}
	if got := story(run.ID, events); len(filter(got, "intervention:")) != 1 {
		t.Fatalf("one intervention receipt: %v", got)
	}

	// the false success: the product returns the receipt that equals the choice and does nothing. The effect the witness reads is absent, so the verdict fails.
	liar := rb.NewOrderPublisher(true)
	liarBinding := liar.Binding()
	liarBinding.Interventions[rb.FlushCache] = func(context.Context, *bs.InterventionCall) error { return nil }
	falseRun := s.createBound(t, "bind-intervene-false", derived, liarBinding.Declaration("order-publisher", "1.0.0", flush))
	falseEnded := s.serve(s.scenarios, falseRun, liarBinding, bs.NewJournal())
	falseResult, _ := s.finish(t, falseRun.ID)
	outcomeIs(t, falseResult, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED)
	failedCheck := false
	for _, a := range falseResult.GetOutcome().GetAssertions() {
		failedCheck = failedCheck || a.GetName() == progressCheck && !a.GetPassed()
	}
	if !failedCheck || passed(falseResult) {
		t.Fatalf("a receipt without its effect fails the witness and is never a pass: %v", falseResult.GetOutcome())
	}
	<-falseEnded
}

func filter(items []string, prefix string) []string {
	var out []string
	for _, item := range items {
		if strings.HasPrefix(item, prefix) {
			out = append(out, item)
		}
	}
	return out
}

func TestWorkflowBind_ReconnectDoesNotRepeatTheEffect(t *testing.T) {
	s := connect(t)
	// The stream is cut after the Nth message the host sent: while the product is opening, while an operation runs, between two operations. The
	// consumer reattaches at a higher epoch and says, from its own journal, where it stands; no operation is performed twice and the run passes.
	for _, cutAfter := range []int{2, 4, 6} {
		publisher := rb.NewOrderPublisher(true)
		binding := publisher.Binding()
		calls := count(binding)
		d := s.instantiate(t, idempotentProduce)
		run := s.createBound(t, "bind-reconnect-"+string(rune('0'+cutAfter)), d, binding.Declaration("order-publisher", "1.0.0"))
		client := s.through(t, &network{cutAfter: cutAfter})
		ended := s.serve(client, run, binding, bs.NewJournal())
		result, events := s.finish(t, run.ID)
		if !passed(result) {
			t.Fatalf("cut after message %d: the run passes: %v", cutAfter, result.GetOutcome())
		}
		if err := <-ended; err != nil {
			t.Fatalf("cut after message %d: %v", cutAfter, err)
		}
		if worst, n := calls.most(); n != 1 {
			t.Fatalf("cut after message %d: %s was performed %d times", cutAfter, worst, n)
		}
		got := story(run.ID, events)
		if !contains(got, "reattached@2") || !contains(got, "lost@1") {
			t.Fatalf("cut after message %d: the session was lost and reattached at a higher epoch: %v", cutAfter, got)
		}
		for _, line := range got {
			if strings.HasSuffix(line, "#3") {
				t.Fatalf("cut after message %d: an invocation was delivered a third time: %v", cutAfter, got)
			}
		}
	}
}

func TestWorkflowBind_UnsupportedRegistrationIsRefusedBeforeProvisioning(t *testing.T) {
	s := connect(t)
	// a product that registers only some of the operations of the experiment: unsupported at preflight, and nothing is provisioned or asked of it
	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	delete(binding.Operations, "readback")
	calls := count(binding)
	declaration := binding.Declaration("order-publisher", "1.0.0")
	d := s.instantiate(t, idempotentProduce)
	pre := s.preflightBound(t, d, declaration)
	if pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || pre.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
		pre.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("an operation the product does not register is unsupported at preflight: %v", pre)
	}
	run := s.createBound(t, "bind-unsupported", d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED)
	if passed(result) || len(result.GetBootstrapServers()) != 0 {
		t.Fatalf("an unsupported registration is never a pass and provisions nothing: %v", result)
	}
	if err := <-ended; err != nil {
		t.Fatalf("a consumer attaching to a run that ended is told so and stops: %v", err)
	}
	if calls.total() != 0 {
		t.Fatalf("the product was never asked to do anything: %v", calls.calls)
	}
}

func TestWorkflowBind_CancelAndDeadlineEndTheRun(t *testing.T) {
	// the host's bound on one invocation is shortened by its launch argument; the test reads states, never durations
	s := connect(t, "--binding-action-millis", "3000", "--binding-heartbeat-millis", "100000")
	hang := func(publisher *rb.OrderPublisher, started, released chan struct{}) *bs.Binding {
		binding := publisher.Binding()
		produce := binding.Operations["produce"]
		binding.Operations["produce"] = func(ctx context.Context, call *bs.Call) (*remotev1.ActorCompletionReport, error) {
			close(started)
			select { // a product operation that does not answer until it is told to stop
			case <-ctx.Done():
				close(released)
				return nil, ctx.Err()
			case <-time.After(time.Minute):
				return produce(ctx, call)
			}
		}
		return binding
	}
	// the one invocation the run is waiting on is the only one that was ever outstanding: the lane never advances past an unanswered operation
	oneUnanswered := func(run string, events []*remotev1.RunEvent) bool {
		sent, admitted := 0, 0
		for _, line := range story(run, events) {
			if strings.HasPrefix(line, "sent:") && !strings.HasPrefix(line, "sent:open#") {
				sent++
			}
			if strings.HasPrefix(line, "admitted:") {
				admitted++
			}
		}
		return sent-admitted == 1
	}

	// an invocation that overruns its bound ends the run, and the consumer is told to stop: its operation is aborted and it releases
	d := s.instantiate(t, idempotentProduce)
	overrunStarted, overrunReleased := make(chan struct{}), make(chan struct{})
	slow := hang(rb.NewOrderPublisher(true), overrunStarted, overrunReleased)
	run := s.createBound(t, "bind-deadline", d, slow.Declaration("order-publisher", "1.0.0"))
	ended := s.serve(s.scenarios, run, slow, bs.NewJournal())
	result, events := s.finish(t, run.ID)
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INFRASTRUCTURE_ERROR)
	if !strings.Contains(result.GetOutcome().GetDetail(), "binding exceeded bound") {
		t.Fatalf("the overrun is the reason: %v", result.GetOutcome())
	}
	<-overrunReleased
	<-ended
	if !oneUnanswered(run.ID, events) {
		t.Fatalf("the lane never advanced past the operation that overran: %v", story(run.ID, events))
	}

	// CancelRun with an invocation outstanding: cancelled, the consumer told to stop, its operation aborted, and no later action invoked
	cancelStarted, cancelReleased := make(chan struct{}), make(chan struct{})
	stuck := hang(rb.NewOrderPublisher(true), cancelStarted, cancelReleased)
	cancelRun := s.createBound(t, "bind-cancel", s.instantiate(t, idempotentProduce), stuck.Declaration("order-publisher", "1.0.0"))
	cancelEnded := s.serve(s.scenarios, cancelRun, stuck, bs.NewJournal())
	<-cancelStarted // the operation that does not answer is in flight: the run is waiting on it, which is when a consumer would cancel
	cancelled := make(chan *remotev1.Run, 1)
	go func() {
		run, _ := s.scenarios.CancelRun(s.ctx, &remotev1.CancelRunRequest{RunId: cancelRun.ID})
		cancelled <- run
	}()
	cancelResult, cancelEvents := s.finish(t, cancelRun.ID)
	outcomeIs(t, cancelResult, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED)
	<-cancelReleased
	<-cancelEnded
	<-cancelled
	if !oneUnanswered(cancelRun.ID, cancelEvents) {
		t.Fatalf("no later action is invoked after the cancel: %v", story(cancelRun.ID, cancelEvents))
	}
}

// An old host does not know the lane: CreateBoundRun is a separate rpc, so it is answered UNIMPLEMENTED and the request is never read as another
// lane. The consumer treats that as unsupported, opens no session and performs nothing.
type oldHost struct {
	remotev1.UnimplementedScenariosServer
}

func TestWorkflowBind_OldHostRefusesCreateBoundRun(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	remotev1.RegisterScenariosServer(server, &oldHost{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	scenarios := remotev1.NewScenariosClient(conn)

	publisher := rb.NewOrderPublisher(true)
	binding := publisher.Binding()
	calls := count(binding)
	_, err = scenarios.CreateBoundRun(context.Background(), &remotev1.CreateBoundRunRequest{IdempotencyKey: "old-1", Definition: definition("old-host"),
		Binding: binding.Declaration("order-publisher", "1.0.0"), RequiredFeatures: []string{bindingFeature}})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("an old host answers the new lane UNIMPLEMENTED and never reads it as another lane: %v", err)
	}
	// and a consumer that tries to serve a session on such a host is refused the same way, and performs nothing
	run := bs.Run{ID: "run-1", Digest: "digest"}
	served := make(chan error, 1)
	go func() { served <- binding.Serve(context.Background(), scenarios, run, bs.NewJournal()) }()
	select {
	case err := <-served:
		if err == nil || status.Code(errorCause(err)) != codes.Unimplemented {
			t.Fatalf("serving against an old host fails as unsupported: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a consumer refused as unsupported does not retry forever")
	}
	if calls.total() != 0 {
		t.Fatalf("nothing was performed: %v", calls.calls)
	}
}

// errorCause unwraps the refusal a binding wraps with context.
func errorCause(err error) error {
	for {
		unwrapped, ok := err.(interface{ Unwrap() error })
		if !ok || unwrapped.Unwrap() == nil {
			return err
		}
		err = unwrapped.Unwrap()
	}
}
