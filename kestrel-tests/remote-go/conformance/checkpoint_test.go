// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func checkpointStep(name string) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_AwaitWorkloadCheckpoint{AwaitWorkloadCheckpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: name}}}
}
func resumeStep(name string) *remotev1.ScenarioStep {
	return &remotev1.ScenarioStep{Kind: &remotev1.ScenarioStep_ResumeWorkload{ResumeWorkload: &remotev1.ResumeWorkloadStep{Name: name}}}
}

func TestCooperativeCheckpointArmsForLaterTrafficAndRequiresExplicitPermission(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("checkpoint")
	d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(2)}
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(), checkpointStep("first"), awaitSignalStep("intervene"),
		{Kind: &remotev1.ScenarioStep_PrepareObservation{PrepareObservation: &remotev1.PrepareObservationStep{RuleId: "late", Selector: produceOfT0()}}},
		resumeStep("first"),
		{Kind: &remotev1.ScenarioStep_AwaitObservation{AwaitObservation: &remotev1.AwaitObservationStep{RuleId: "late"}}},
		checkpointStep("second"), resumeStep("second"), awaitWorkloadStep(),
	}
	op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: "checkpoint", Definition: d, Target: kfakeTarget(), RequiredFeatures: []string{"scenario.workload-checkpoint.v1"}})
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, op)
	running := f.awaitPublished(t, id)
	if !slices.Equal(running.GetWorkloadCheckpoints(), []string{"first", "second"}) {
		t.Fatalf("wrong checkpoint order: %v", running)
	}
	arrival := func(name string) (*remotev1.Run, error) {
		return f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id, Checkpoint: &name})
	}
	_, err = arrival("second")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = arrival("")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	produce(t, running.GetBootstrapServers()[0])
	for i := 0; i < 2; i++ {
		arrived, err := arrival("first")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(arrived.GetArrivedWorkloadCheckpoints(), []string{"first"}) || len(arrived.GetResumedWorkloadCheckpoints()) != 0 {
			t.Fatalf("arrival duplicated or granted permission before intervention: %v", arrived)
		}
	}
	if _, err := f.signalBarrier(t, id, "intervene"); err != nil {
		t.Fatal(err)
	}
	resumed := f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return contains(r.GetResumedWorkloadCheckpoints(), "first") || r.GetState() == remotev1.RunState_RUN_STATE_TERMINAL
	})
	if !slices.Equal(resumed.GetResumedWorkloadCheckpoints(), []string{"first"}) || stepStates(resumed)["4"] != remotev1.StepState_STEP_STATE_COMPLETED {
		t.Fatalf("resumed before acknowledged preparation: %v", resumed)
	}
	produce(t, running.GetBootstrapServers()[0])
	if _, err := arrival("second"); err != nil {
		t.Fatal(err)
	}
	both := f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return contains(r.GetResumedWorkloadCheckpoints(), "second") || r.GetState() == remotev1.RunState_RUN_STATE_TERMINAL
	})
	if !slices.Equal(both.GetResumedWorkloadCheckpoints(), []string{"first", "second"}) {
		t.Fatalf("second checkpoint not released: %v", both)
	}
	f.signalWorkload(t, id)
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) || stepStates(done)["6"] != remotev1.StepState_STEP_STATE_COMPLETED {
		t.Fatalf("late observation not established: %v", done)
	}
	events, err := f.streamRun(t, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	var phases []string
	for _, event := range events {
		if phase := event.GetWorkloadCheckpointChanged(); phase != nil {
			suffix := ":arrived"
			if phase.GetResumed() {
				suffix = ":resumed"
			}
			phases = append(phases, phase.GetName()+suffix)
		}
	}
	if !slices.Equal(phases, []string{"first:arrived", "first:resumed", "second:arrived", "second:resumed"}) {
		t.Fatalf("wrong checkpoint event history: %v", phases)
	}
}

func TestCancellationOfPausedRemoteWorkloadNeverGrantsPermission(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("cancel-checkpoint")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("pause"), awaitSignalStep("never"), resumeStep("pause"), awaitWorkloadStep()}
	id := f.createRun(t, "cancel-checkpoint", d)
	f.awaitPublished(t, id)
	name := "pause"
	if _, err := f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id, Checkpoint: &name}); err != nil {
		t.Fatal(err)
	}
	waiting := f.awaitRun(t, id, func(r *remotev1.Run) bool {
		return stepStates(r)["3"] == remotev1.StepState_STEP_STATE_RUNNING || r.GetState() == remotev1.RunState_RUN_STATE_TERMINAL
	})
	if stepStates(waiting)["3"] != remotev1.StepState_STEP_STATE_RUNNING {
		t.Fatalf("never established pause: %v", waiting)
	}
	f.cancelRun(t, id)
	done := f.awaitTerminal(t, id)
	if done.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED || len(done.GetResumedWorkloadCheckpoints()) != 0 || !slices.Equal(done.GetArrivedWorkloadCheckpoints(), []string{"pause"}) {
		t.Fatalf("cancellation granted permission: %v", done)
	}
}
