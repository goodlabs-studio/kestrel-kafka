// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W7: cancelling a running run ends it CANCELLED; cancelling a run that already has a result
// returns that result, never a rewritten one.
func TestWorkflowCancel_RunningRunEndsCancelledAndTheStreamSaysSo(t *testing.T) {
	s := connect(t)
	id, events := s.create("cancel-1", definition("cancel"))
	published := await(t, events, isEndpoints)
	if !isEndpoints(published) {
		t.Fatalf("the run ended before it announced its endpoints: %v", published)
	}
	bootstrap := published.GetEndpointsPublished().GetBootstrapServers()[0]
	if !canDial(bootstrap) {
		t.Fatalf("the cluster the run opened answers while it runs: %s", bootstrap)
	}

	cancelled, err := s.scenarios.CancelRun(s.ctx, &remotev1.CancelRunRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.GetState() != remotev1.RunState_RUN_STATE_TERMINAL || cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("a cancelled run is terminal and CANCELLED: %v", cancelled)
	}
	// The stream says the same, and ends with it.
	if outcome := await(t, events, isTerminal).GetTerminal().GetOutcome(); outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED {
		t.Fatalf("the terminal event carries the cancellation: %v", outcome)
	}
	// A run is terminal only after its own cleanup, so no wait follows: the cluster it opened is already released.
	if canDial(bootstrap) {
		t.Fatalf("a terminal cancelled run has released its cluster, but %s still answers", bootstrap)
	}
}

func TestWorkflowCancel_CancelNeverRewritesATerminalResult(t *testing.T) {
	s := connect(t)
	id, events := s.create("cancel-2", definition("cancel-terminal"))
	published := await(t, events, isEndpoints)
	produce(t, published.GetEndpointsPublished().GetBootstrapServers()[0])
	if _, err := s.scenarios.SignalWorkload(s.ctx, &remotev1.SignalWorkloadRequest{RunId: id, Barrier: "gate"}); err != nil {
		t.Fatal(err)
	}
	pause := "pause"
	if _, err := s.scenarios.SignalWorkload(s.ctx, &remotev1.SignalWorkloadRequest{RunId: id, Checkpoint: &pause, AwaitResumeMillis: 60000, RequiredFeatures: []string{runSync}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.scenarios.SignalWorkload(s.ctx, &remotev1.SignalWorkloadRequest{RunId: id}); err != nil {
		t.Fatal(err)
	}
	recorded := await(t, events, isTerminal).GetTerminal().GetOutcome()
	if recorded.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED {
		t.Fatalf("the run is not a pass: %v", recorded)
	}
	// Cancelling now races nothing and changes nothing: the recorded result is returned, every time.
	for i := 0; i < 2; i++ {
		after, err := s.scenarios.CancelRun(s.ctx, &remotev1.CancelRunRequest{RunId: id})
		if err != nil {
			t.Fatal(err)
		}
		if after.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED {
			t.Fatalf("cancelling a terminal run never rewrites its result: %v", after)
		}
	}
}
