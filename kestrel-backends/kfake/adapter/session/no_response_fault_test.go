// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// Scenario: an error fault cannot be applied to an unacknowledged Produce (ADR-0015 section 8, #56).
//
//	Given a fault armed for a Produce and matched by a request that has no response (acks=0)
//	When the executor decides for that request
//	Then the run fails for the contracted reason
//	And the fault is not applied and no FaultApplied is recorded
//	And no substitute action is executed: the only decision is the close that leaves the client
//	    not waiting, which is cleanup and is never recorded as the fault.
//
// The control-API test sees only the failure: a failed recorder fails every subscription at once, so the
// events recorded before the failure cannot be read through observation, and a message saying the fault
// was not applied is not evidence that it was not. The sequence the recorder has reached is readable
// either way and moves with every event recorded, so it is the evidence here: a FaultApplied recorded
// before the failure would advance it.
func TestAFaultThatCannotBeExecutedOnARequestWithNoResponseRecordsNothingAndSubstitutesNothing(t *testing.T) {
	selectsNothing := func(cluster.PartialSpec) cluster.PartialResult { return cluster.PartialResult{} }
	cases := []struct {
		name       string
		rule       Rule
		noResponse bool
		rewrite    func(cluster.PartialSpec) cluster.PartialResult
		reason     string
	}{
		{
			name:       "an error answer",
			rule:       Rule{ID: "r1", API: capability.ProduceAPI, Phase: capability.PhaseBeforeApply, Action: ActionReturnError, ErrorCode: 10},
			noResponse: true,
			reason:     "a ReturnError cannot be executed on a request that has no response (a Produce with acks=0)",
		},
		{
			name:       "a response patch",
			rule:       Rule{ID: "r1", API: capability.ProduceAPI, Phase: capability.PhaseBeforeSend, Action: ActionPatchResponse},
			noResponse: true,
			reason:     "a response patch cannot be executed on a request that has no response (a Produce with acks=0)",
		},
		{
			name:       "a partition error",
			rule:       Rule{ID: "r1", API: capability.ProduceAPI, Phase: capability.PhaseBeforeApply, Action: ActionReturnPartitionError, ErrorCode: 10},
			noResponse: true,
			reason:     "a ReturnPartitionError cannot be executed on a request that has no response (a Produce with acks=0)",
		},
		{
			// The same fail-closed rule for a request that does have a response but selects nothing the fault could act on.
			name:    "a partition error that selects nothing",
			rule:    Rule{ID: "r1", API: capability.ProduceAPI, Phase: capability.PhaseBeforeApply, Action: ActionReturnPartitionError, ErrorCode: 10},
			rewrite: selectsNothing,
			reason:  "no partition of the request is selected",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, before := newDecidingSession(t)
			s.matched(c.rule, 1, requestmatch.Match{RuleID: c.rule.ID, Request: requestmatch.Request{ID: "req-1", API: capability.ProduceAPI}}, 1)

			d := s.decide(cluster.Request{NoResponse: c.noResponse, Rewrite: c.rewrite})

			if d.Kind != cluster.Disconnect {
				t.Fatalf("the only decision for a fault that cannot be executed is the cleanup close, got kind %v (Answer would be an error answered, Proceed the request applied)", d.Kind)
			}
			if after := s.Recorder().Latest(); after != before {
				t.Fatalf("executing the fault recorded %d event(s) before the run failed (sequence %d -> %d): a fault that was not applied has no FaultApplied, and the close is not recorded as it",
					after-before, before, after)
			}
			_, err := s.Recorder().Subscribe(recorder.StartOfSession())
			if !errors.Is(err, recorder.ErrRecorderFailed) {
				t.Fatalf("the run must fail, got %v", err)
			}
			for _, part := range []string{"rule " + c.rule.ID, c.reason, "the fault was not applied"} {
				if !strings.Contains(err.Error(), part) {
					t.Fatalf("the failure must say %q, got %q", part, err.Error())
				}
			}
		})
	}
}

// The other fail-closed paths of the executor have the same shape and the same gap: each tells the run it
// failed and claims nothing was done, and the control-API test cannot read what was recorded before the
// failure. A hold that has nothing to watch, and a trigger that cannot run its mutation, record no
// FaultApplied: a trigger's FaultApplied means the mutation completed.
func TestAFaultThatFailsClosedRecordsNoFaultAppliedForWhatItDidNotDo(t *testing.T) {
	trigger := func(p *pendingFault, move *MoveSpec) func(*Session) {
		return func(s *Session) { s.runTrigger(p, move) }
	}
	base := func() *pendingFault {
		return &pendingFault{rule: "r1", request: "req-1", phase: capability.PhaseBeforeApply, action: ActionApplyMutation, matched: 1, gen: 1}
	}
	withCoordinator := base()
	withCoordinator.coord = &CoordinatorMove{Key: "g", To: 99}
	cases := []struct {
		name   string
		run    func(*Session)
		reason string
	}{
		{
			name: "a request that no observed connection holds cannot be held",
			run: func(s *Session) {
				p := &pendingFault{rule: "r1", request: "req-1", phase: capability.PhaseBeforeApply, action: ActionHoldRequest, matched: 1, gen: 1}
				if d := s.holdRequest(s.cl.Transport(), p); d.Kind != cluster.Disconnect {
					t.Fatalf("a request that cannot be held is not held, applied or answered: got kind %v", d.Kind)
				}
			},
			reason: "the request cannot be held",
		},
		{name: "a trigger without a mutation", run: trigger(base(), nil), reason: "carries no mutation the backend can run"},
		{name: "a leader move that fails", run: trigger(base(), &MoveSpec{Topic: "absent", Partition: 0, Node: 99}), reason: "the triggered leader move"},
		{name: "a coordinator move that fails", run: trigger(withCoordinator, nil), reason: "the triggered coordinator move"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, before := newDecidingSession(t)

			c.run(s)

			if after := s.Recorder().Latest(); after != before {
				t.Fatalf("failing closed recorded %d event(s) (sequence %d -> %d): nothing was done, so no FaultApplied", after-before, before, after)
			}
			_, err := s.Recorder().Subscribe(recorder.StartOfSession())
			if !errors.Is(err, recorder.ErrRecorderFailed) || !strings.Contains(err.Error(), "rule r1") || !strings.Contains(err.Error(), c.reason) {
				t.Fatalf("the run must fail naming rule r1 and %q, got %v", c.reason, err)
			}
		})
	}
}

// The control for the tests above: the recorded sequence does move when a FaultApplied is recorded, so that
// "unchanged" in the cases above cannot be a measurement that never changes. The same rule on a request
// that has a response is applied, and the run does not fail.
func TestTheSequenceTheFaultTestsReadMovesWhenAFaultIsRecordedAsApplied(t *testing.T) {
	s, before := newDecidingSession(t)
	rule := Rule{ID: "r1", API: capability.ProduceAPI, Phase: capability.PhaseBeforeApply, Action: ActionReturnError, ErrorCode: 10}
	s.matched(rule, 1, requestmatch.Match{RuleID: rule.ID, Request: requestmatch.Request{ID: "req-1", API: capability.ProduceAPI}}, 1)

	d := s.decide(cluster.Request{NoResponse: false})

	if d.Kind != cluster.Answer || d.ErrorCode != 10 {
		t.Fatalf("a request that has a response is answered with the error, got %+v", d)
	}
	if after := s.Recorder().Latest(); after != before+1 {
		t.Fatalf("applying the fault records exactly its FaultApplied: sequence %d -> %d", before, after)
	}
	if _, err := s.Recorder().Subscribe(recorder.StartOfSession()); err != nil {
		t.Fatalf("an applied fault does not fail the run: %v", err)
	}
}

// newDecidingSession starts a session and returns it with the recorder's sequence at the start of the case.
func newDecidingSession(t *testing.T) (*Session, uint64) {
	t.Helper()
	s, err := New(context.Background(), "s1", cluster.Spec{Brokers: 1, Major: 3, Minor: 7}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, s.Recorder().Latest()
}
