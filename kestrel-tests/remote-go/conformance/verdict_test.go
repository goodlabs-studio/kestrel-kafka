// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows of verdict and diagnostic assertions (C135, C136, #205): `assertions` is the verdict of a pass or a
// conclusive failure, `diagnostic_assertions` what had been decided when a cancelled or an infrastructure-error run ended. A
// real host and the real kfake sidecar; the Java suite implements the same ids.

func TestC135_aRunOutcomeCarriesItsVerdictAssertionsOnlyForAPassOrAFailureAndWhatWasDecidedBeforeACancellationOrAnInfrastructureErrorOnlyAsDiagnostics(t *testing.T) {
	f := newFixture(t)
	passing := scenarioDefinition("c135")
	passing.Steps = []*remotev1.ScenarioStep{
		witnessAfter("ends", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	passing.Assertions = append(passing.Assertions, stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))))
	passed := f.runToEnd(t, "k1", passing)
	wrong := scenarioDefinition("c135b")
	wrong.Assertions = []*remotev1.ScenarioAssertion{countAssertion(i32p(0), countRequests, countExactly, u64p(5))}
	failed := f.runToEnd(t, "k2", wrong)
	wait := scenarioDefinition("c135c")
	wait.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	waiting := f.createRun(t, "k3", wait)
	f.awaitPublished(t, waiting)
	cancelled := f.cancelRun(t, waiting)

	if passed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED || len(passed.GetOutcome().GetAssertions()) == 0 ||
		len(passed.GetOutcome().GetDiagnosticAssertions()) != 0 {
		t.Fatalf("a pass is its verdict and no diagnostic: %v", passed.GetOutcome())
	}
	hasFailing := false
	for _, a := range failed.GetOutcome().GetAssertions() {
		hasFailing = hasFailing || !a.GetPassed()
	}
	if failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || !hasFailing || len(failed.GetOutcome().GetDiagnosticAssertions()) != 0 {
		t.Fatalf("a conclusive failure is its verdict and no diagnostic: %v", failed.GetOutcome())
	}
	if cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED ||
		len(cancelled.GetOutcome().GetAssertions()) != 0 || len(cancelled.GetOutcome().GetDiagnosticAssertions()) != 0 {
		t.Fatalf("a cancellation before any evaluation invents nothing: %v", cancelled.GetOutcome())
	}
	events, err := f.streamRun(t, f.createRun(t, "k2", wrong), nil)
	if err != nil || len(events) == 0 || !proto.Equal(events[len(events)-1].GetTerminal().GetOutcome(), failed.GetOutcome()) {
		t.Fatalf("the terminal event says what the run says: %v %v", events, err)
	}
}

func TestC136_aConsumerNeverReadsADiagnosticAssertionAsAVerdictNorAnOutcomeThatCarriesOnlyDiagnosticsAsAPass(t *testing.T) {
	ok := &remotev1.AssertionOutcome{Name: "a", Passed: true}
	onlyDiagnostics := func(kind remotev1.RunOutcomeKind) *remotev1.Run {
		return &remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL,
			Outcome: &remotev1.RunOutcome{Kind: kind, DiagnosticAssertions: []*remotev1.AssertionOutcome{ok}}}
	}
	if isRunPass(onlyDiagnostics(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED)) {
		t.Fatalf("a pass whose only assertions are diagnostics decided nothing")
	}
	for kind := range remotev1.RunOutcomeKind_name {
		if isRunPass(onlyDiagnostics(remotev1.RunOutcomeKind(kind))) {
			t.Fatalf("outcome kind %d carrying only diagnostics is never a pass", kind)
		}
	}
	withBoth := &remotev1.Run{State: remotev1.RunState_RUN_STATE_TERMINAL, Outcome: &remotev1.RunOutcome{
		Kind: remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED, Assertions: []*remotev1.AssertionOutcome{ok},
		DiagnosticAssertions: []*remotev1.AssertionOutcome{{Name: "d", Passed: false}}}}
	if !isRunPass(withBoth) {
		t.Fatalf("a diagnostic is not a verdict either way")
	}
	if readRun(onlyDiagnostics(remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED)) != runTerminal ||
		readRun(onlyDiagnostics(remotev1.RunOutcomeKind(77))) != runUnrecognised {
		t.Fatalf("an unknown kind stays unrecognised whatever it carries")
	}
}
