// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W11: a response is lost on the way back, and the consumer cannot know whether the mutation happened. It replays it: a
// creation under the same key returns the recorded operation and the same run, never a second one, and a signal says whether it changed
// the run or the run already stood as it says. Nothing is ever repeated blindly, so no effect is ever duplicated.
func TestWorkflowReconcile_LostResponsesReplayEveryMutation(t *testing.T) {
	s := connect(t)
	create := &remotev1.CreateRunRequest{RequiredFeatures: withContract(nil), IdempotencyKey: "reconcile-1", Definition: definition("reconcile"), Target: target()}
	first, err := s.scenarios.CreateRun(s.ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	// The first response was lost: the same key, the same request.
	for attempt := 0; attempt < 2; attempt++ {
		replay, err := s.scenarios.CreateRun(s.ctx, create)
		if err != nil || !proto.Equal(replay, first) {
			t.Fatalf("a replayed creation is the recorded operation and the same run: %v %v", replay, err)
		}
	}
	id := first.GetCreateRun().GetRunId()
	events, err := s.scenarios.StreamRunEvents(s.ctx, &remotev1.StreamRunEventsRequest{RunId: id, RequiredFeatures: []string{runSync}})
	if err != nil {
		t.Fatal(err)
	}
	published := await(t, events, isEndpoints)
	produce(t, published.GetEndpointsPublished().GetBootstrapServers()[0])

	// Every signal is answered with its disposition: admitted when it changed the run, replayed when it already stood.
	gate := &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: []string{signals},
		Signal: &remotev1.SignalRunRequest_Barrier{Barrier: &remotev1.BarrierSignal{Name: "gate"}}}
	arrival := s.arrival(id, "pause")
	complete := s.complete(id)
	for _, signal := range []*remotev1.SignalRunRequest{gate, arrival, complete} {
		response, err := s.scenarios.SignalRun(s.ctx, signal)
		if err != nil || response.GetDisposition() != remotev1.SignalDisposition_SIGNAL_DISPOSITION_ADMITTED {
			t.Fatalf("the first signal changes the run: %v %v", response, err)
		}
	}
	outcome := await(t, events, isTerminal).GetTerminal().GetOutcome()
	if outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED {
		t.Fatalf("the run is not a pass: %v", outcome)
	}
	// Their responses were lost: replaying each of them, even after the run ended, changes nothing and says so.
	done, err := s.scenarios.GetRun(s.ctx, &remotev1.GetRunRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	for _, signal := range []*remotev1.SignalRunRequest{gate, arrival, complete} {
		response, err := s.scenarios.SignalRun(s.ctx, signal)
		if err != nil || response.GetDisposition() != remotev1.SignalDisposition_SIGNAL_DISPOSITION_REPLAYED || !proto.Equal(response.GetRun(), done) {
			t.Fatalf("a replayed signal is a replay and returns the run unchanged: %v %v", response, err)
		}
	}
}
