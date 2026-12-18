// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Run synchronization (#525, S3; feature scenario.run-sync.v1). A consumer waits on the run's own events and on the arrival it
// makes, never on a loop of GetRun: rows C223 to C226, which the Java suite implements under the same ids.

const runSyncFeature = "scenario.run-sync.v1"

// awaitEvent reads the run's own stream, from its first event, until an event satisfies wanted, and releases the stream. It fails if
// the run ends first, which is what makes a wait that can no longer succeed end at once instead of at its bound.
func (f *fixture) awaitEvent(t *testing.T, id string, wanted func(*remotev1.RunEvent) bool) *remotev1.RunEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(f.h.principal(), 90*time.Second)
	defer cancel()
	stream, err := f.scenarios().StreamRunEvents(ctx, &remotev1.StreamRunEventsRequest{RunId: id, RequiredFeatures: []string{runSyncFeature}})
	if err != nil {
		t.Fatalf("streaming the run's events: %v", err)
	}
	for {
		event, err := stream.Recv()
		if err != nil {
			t.Fatalf("the run's events ended before the awaited one: %v", err)
		}
		if wanted(event) {
			return event
		}
		if event.GetTerminal() != nil {
			t.Fatalf("the run ended before the awaited event: %v", event.GetTerminal().GetOutcome())
		}
	}
}

func isEndpointsPublished(e *remotev1.RunEvent) bool { return e.GetEndpointsPublished() != nil }

func count(events []*remotev1.RunEvent, is func(*remotev1.RunEvent) bool) int {
	n := 0
	for _, e := range events {
		if is(e) {
			n++
		}
	}
	return n
}

func TestC223_aRunAnnouncesTheBootstrapServersOfItsExternalWorkloadAsOneEventRecordedWithTheirPublicationAndARunThatNeverPublishesHasNone(t *testing.T) {
	f := newFixture(t)
	if !slices.Contains(f.hostFeatures(t), runSyncFeature) {
		t.Fatalf("the host does not list %s", runSyncFeature)
	}
	id := f.createRun(t, "k1", scenarioDefinition("c223"))
	// Read live, with no poll of GetRun: the event is what says the workload can connect.
	published := f.awaitEvent(t, id, isEndpointsPublished)
	servers := published.GetEndpointsPublished().GetBootstrapServers()
	if len(servers) == 0 {
		t.Fatalf("the event names the bootstrap servers: %v", published)
	}
	// Recorded with the publication itself: a reader that has seen the event finds the same addresses on the run, with no wait.
	run := f.getRun(t, id)
	if run.GetState() != remotev1.RunState_RUN_STATE_RUNNING || !slices.Equal(run.GetBootstrapServers(), servers) {
		t.Fatalf("the run carries what the event announced: %v", run)
	}
	// A reader that connects later replays it from the retained window.
	if again := f.awaitEvent(t, id, isEndpointsPublished); !proto.Equal(again, published) {
		t.Fatalf("a later reader replays the same event: %v %v", again, published)
	}
	produce(t, servers[0])
	f.signalWorkload(t, id)
	f.awaitTerminal(t, id)
	events, err := f.streamRun(t, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := count(events, isEndpointsPublished); n != 1 {
		t.Fatalf("at most once per run: %d", n)
	}
	var running, announced int
	for i, e := range events {
		if e.GetStateChanged().GetState() == remotev1.RunState_RUN_STATE_RUNNING {
			running = i
		}
		if isEndpointsPublished(e) {
			announced = i
		}
	}
	if announced <= running || announced >= len(events)-1 || events[len(events)-1].GetTerminal() == nil {
		t.Fatalf("the announcement follows RUNNING and precedes the terminal event: running %d, announced %d of %d", running, announced, len(events))
	}

	// A run that ends before it publishes (a mutation the backend does not advertise is refused at preflight, before any cluster is
	// open) ends with its terminal event and no endpoints.
	d := scenarioDefinition("c223b")
	d.Steps = []*remotev1.ScenarioStep{
		mutationStep(&remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
			ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t", Partitions: u32p(2)}}}),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	refused := f.createRun(t, "k2", d)
	if got := f.awaitTerminal(t, refused); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED {
		t.Fatalf("the definition cannot run on this backend: %v", got)
	}
	events, err = f.streamRun(t, refused, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := count(events, isEndpointsPublished); n != 0 || events[len(events)-1].GetTerminal() == nil {
		t.Fatalf("a run that never published announces no endpoints and ends with its terminal event: %v", events)
	}
}

func TestC224_aRunAnnouncesTheAdmissionOfTheCompletionClaimAndOfAnInterventionReceiptOnceEachInTheOrderTheyHappened(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	writer := &remotev1.ActorRef{Actor: "writer"}
	d := scenarioDefinition("c224")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("cut"), resumeStep("cut"), awaitWorkloadStep()}
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_Checkpoint{Checkpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "cut"}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		},
		InterventionCheckpoints: []string{"cut"}})
	slot := &remotev1.InterventionBinding{Checkpoint: "cut", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: "restart-proxy"}
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "c224", Definition: d, Target: kfakeTarget(),
		RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-restarter", Interventions: []*remotev1.InterventionBinding{slot}}})
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	id := runIDOf(t, op)
	published := f.awaitEvent(t, id, isEndpointsPublished).GetEndpointsPublished()
	produce(t, published.GetBootstrapServers()[0])
	cut := "cut"
	arrival := arrivalSignal(id, cut, &remotev1.InterventionReceipt{Binding: slot}, 60000, features...)
	for i := 0; i < 2; i++ { // an exact replay announces nothing again
		run, err := f.signal(arrival)
		if err != nil || !slices.Equal(run.GetResumedWorkloadCheckpoints(), []string{"cut"}) {
			t.Fatalf("the arrival is answered once resume is granted: %v %v", run, err)
		}
	}
	report := &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3), Actors: []*remotev1.ActorObservation{{Actor: "writer"}}}
	for i := 0; i < 2; i++ {
		if _, err := f.signal(actorSignal(id, report, features...)); err != nil {
			t.Fatalf("reporting completion: %v", err)
		}
	}
	if done := f.awaitTerminal(t, id); !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	events, err := f.streamRun(t, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	var story []string
	var receipts []string
	for _, e := range events {
		switch {
		case e.GetWorkloadCheckpointChanged() != nil && !e.GetWorkloadCheckpointChanged().GetResumed():
			story = append(story, "arrived")
		case e.GetWorkloadCheckpointChanged() != nil:
			story = append(story, "resumed")
		case e.GetInterventionRecorded() != nil:
			story = append(story, "intervention")
			receipts = append(receipts, e.GetInterventionRecorded().GetCheckpoint())
		case e.GetCompletionAccepted() != nil:
			story = append(story, "completion")
		case e.GetTerminal() != nil:
			story = append(story, "terminal")
		}
	}
	if !slices.Equal(story, []string{"arrived", "intervention", "resumed", "completion", "terminal"}) || !slices.Equal(receipts, []string{"cut"}) {
		t.Fatalf("each claim is announced once, in the order it happened: %v", story)
	}
}

func TestC225_aCheckpointArrivalMayWaitForResumeWithoutPollingAnAnswerIsStateBasedAndAWaitThatCouldNotBeHonouredIsRefused(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c225")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("first"), awaitSignalStep("gate"), resumeStep("first"), awaitWorkloadStep()}
	id := f.createRun(t, "k1", d)
	published := f.awaitEvent(t, id, isEndpointsPublished).GetEndpointsPublished()
	first := "first"
	// waits keeps why each call's wait ended: a successful call is never by itself permission to resume, only RESUME_GRANTED is.
	var waitsMu sync.Mutex
	waits := map[string]remotev1.ResumeWaitOutcome{}
	waitOf := func(run string) remotev1.ResumeWaitOutcome {
		waitsMu.Lock()
		defer waitsMu.Unlock()
		return waits[run]
	}
	arrive := func(run string, millis uint32, features ...string) (*remotev1.Run, error) {
		response, err := f.scenarios().SignalRun(f.h.principal(), arrivalSignal(run, first, nil, millis, features...))
		waitsMu.Lock()
		waits[run] = response.GetResumeWait()
		waitsMu.Unlock()
		return response.GetRun(), err
	}
	// Refused before anything changes: SignalRun is not asked for by name, or the bound is over the host's limit (a wait on anything but an
	// arrival cannot be written: the field exists only in CheckpointArrival).
	_, err := f.signal(withoutSignals(arrivalSignal(id, first, nil, 100)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	limits, lerr := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if lerr != nil {
		t.Fatal(lerr)
	}
	_, err = arrive(id, limits.GetLimits().GetMaxAwaitMillis()+1, runSyncFeature)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if got := f.getRun(t, id); len(got.GetArrivedWorkloadCheckpoints()) != 0 {
		t.Fatalf("a refused request changed nothing: %v", got)
	}
	// The engine has not granted resume (the gate is closed): the answer is the run as it stands, never an error.
	waited, err := arrive(id, 50, runSyncFeature)
	if err != nil || !slices.Equal(waited.GetArrivedWorkloadCheckpoints(), []string{"first"}) || len(waited.GetResumedWorkloadCheckpoints()) != 0 {
		t.Fatalf("a timeout is an ordinary answer and the arrival stands: %v %v", waited, err)
	}
	if got := waitOf(id); got != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_WAIT_EXPIRED {
		t.Fatalf("a timeout is distinguishable from a grant: %v", got)
	}
	// Granting resume ends the wait: the repeated arrival only waits again, and the answer already holds the resume.
	answered := make(chan *remotev1.Run, 1)
	go func() {
		run, err := arrive(id, 60000, runSyncFeature)
		if err != nil {
			t.Error(err)
		}
		answered <- run
	}()
	if _, err := f.signalBarrier(t, id, "gate"); err != nil {
		t.Fatal(err)
	}
	if run := <-answered; !slices.Equal(run.GetResumedWorkloadCheckpoints(), []string{"first"}) {
		t.Fatalf("the wait ended when resume was granted: %v", run)
	}
	if got := waitOf(id); got != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_RESUME_GRANTED {
		t.Fatalf("only a grant lets the workload continue: %v", got)
	}
	if run, err := arrive(id, 60000, runSyncFeature); err != nil || !slices.Equal(run.GetResumedWorkloadCheckpoints(), []string{"first"}) {
		t.Fatalf("already resumed: answered at once: %v %v", run, err)
	}
	if got := waitOf(id); got != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_RESUME_GRANTED {
		t.Fatalf("already resumed is a grant: %v", got)
	}
	produce(t, published.GetBootstrapServers()[0])
	f.signalWorkload(t, id)
	if done := f.awaitTerminal(t, id); !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	// Cancellation ends the wait with the run as it stands: the checkpoint is never resumed.
	cancelled := f.createRun(t, "k2", d)
	f.awaitEvent(t, cancelled, isEndpointsPublished)
	waiting := make(chan *remotev1.Run, 1)
	go func() {
		run, err := arrive(cancelled, 60000, runSyncFeature)
		if err != nil {
			t.Error(err)
		}
		waiting <- run
	}()
	f.awaitEvent(t, cancelled, func(e *remotev1.RunEvent) bool {
		return e.GetWorkloadCheckpointChanged() != nil && !e.GetWorkloadCheckpointChanged().GetResumed()
	})
	f.cancelRun(t, cancelled)
	ended := <-waiting
	if !slices.Equal(ended.GetArrivedWorkloadCheckpoints(), []string{"first"}) || len(ended.GetResumedWorkloadCheckpoints()) != 0 {
		t.Fatalf("cancellation ended the wait without granting resume: %v", ended)
	}
	if got := waitOf(cancelled); got != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_CANCELLED {
		t.Fatalf("cancellation is distinguishable and is not a grant: %v", got)
	}
	if got := f.awaitTerminal(t, cancelled); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the run is cancelled: %v", got)
	}
}

func TestC226_aWaitPendingOnARunThatEndsByItsOwnDeadlineIsEndedByTheEndNotByItsBoundAndTheRunIsFailedNeverAPass(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c226")
	d.DeadlineMillis = 600
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("first"), awaitSignalStep("gate"), resumeStep("first"), awaitWorkloadStep()}
	id := f.createRun(t, "k1", d)
	f.awaitEvent(t, id, isEndpointsPublished)
	limits, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	first := "first"
	var endedWait remotev1.ResumeWaitOutcome
	arrive := func() (*remotev1.Run, error) {
		response, err := f.scenarios().SignalRun(f.h.principal(), arrivalSignal(id, first, nil, limits.GetLimits().GetMaxAwaitMillis()))
		endedWait = response.GetResumeWait()
		return response.GetRun(), err
	}
	// The gate is never given: the run's deadline ends the run while the wait (the host's whole bound) is pending, and the wait
	// answers because the run ended. Were it waiting out its bound this call would not return within the test's own limit.
	ended, err := arrive()
	if err != nil {
		t.Fatal(err)
	}
	if ended.GetState() != remotev1.RunState_RUN_STATE_TERMINAL || ended.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || isRunPass(ended) {
		t.Fatalf("the wait ended because the run did, and a deadline is a failure, never a pass: %v", ended)
	}
	if !slices.Equal(ended.GetArrivedWorkloadCheckpoints(), []string{"first"}) || len(ended.GetResumedWorkloadCheckpoints()) != 0 {
		t.Fatalf("the arrival stands and never authorized resume by itself: %v", ended)
	}
	if endedWait != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_RUN_ENDED {
		t.Fatalf("the run's own end is distinguishable from a grant and from the wait's bound: %v", endedWait)
	}
	// The same answer from the run's authoritative state and from its stream, and a later wait answers at once with it.
	recorded := f.getRun(t, id)
	if !proto.Equal(recorded.GetOutcome(), ended.GetOutcome()) || stepStates(recorded)["3"] != remotev1.StepState_STEP_STATE_FAILED {
		t.Fatalf("GetRun says what the wait answered: %v %v", recorded, ended)
	}
	if terminal := f.awaitTerminal(t, id); !proto.Equal(terminal.GetOutcome(), ended.GetOutcome()) {
		t.Fatalf("the terminal state carries the same outcome: %v", terminal)
	}
	if again, err := arrive(); err != nil || !proto.Equal(again.GetOutcome(), ended.GetOutcome()) {
		t.Fatalf("a wait on a run that is over answers at once with its outcome: %v %v", again, err)
	}
	if endedWait != remotev1.ResumeWaitOutcome_RESUME_WAIT_OUTCOME_RUN_ENDED {
		t.Fatalf("and says the run ended, never a grant: %v", endedWait)
	}
}
