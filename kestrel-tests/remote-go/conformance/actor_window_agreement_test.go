// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// #525, S23: a window that names an independent log witness has the receipt every read has (ActorCompletionReport.reads, keyed by its action, with the
// partition and offset of each record) and its agreement with the witness is a statement of the definition (ActorReadExpectation.log_witness). The request that names the
// witness requires the statement, so a definition that omits it is refused, and a run is judged against the complete witnessed log, never against anything the host adds.
func TestC292_aWindowThatNamesALogWitnessIsComparedWithItInTheDefinitionsOwnAssertionAndAnOmittedComparisonIsRefused(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	committed := remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED
	writer := &remotev1.ActorRef{Actor: "writer"}
	d := scenarioDefinition("c292")
	d.Steps = []*remotev1.ScenarioStep{witnessQuery("log", logReadQuery("t", 0), remotev1.StateGuarantee_STATE_GUARANTEE_UNORDERED), startWorkloadStep(), awaitWorkloadStep()}
	d.Workload = actorPlan(&remotev1.ActorWorkload{Topic: "t",
		Actors: []*remotev1.WorkloadActor{{Id: "writer", Role: remotev1.WorkloadActorRole_WORKLOAD_ACTOR_ROLE_PRODUCER, MaxInflight: 1}},
		Actions: []*remotev1.ActorAction{
			{Kind: &remotev1.ActorAction_Open{Open: writer}},
			{Kind: &remotev1.ActorAction_ReadValuesWindow{ReadValuesWindow: &remotev1.ActorReadValuesWindow{Partition: 0, Isolation: committed, DurationMillis: 100, LogWitness: "log"}}},
			{Kind: &remotev1.ActorAction_Close{Close: writer}},
		}})
	statement := func(witness string) *remotev1.ScenarioAssertion {
		return &remotev1.ScenarioAssertion{Kind: &remotev1.ScenarioAssertion_ActorRead{ActorRead: &remotev1.ActorReadAssertion{Reads: []*remotev1.ActorReadExpectation{
			{Action: ord(2), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READ_WINDOW, Isolation: committed, Topic: "t", Partition: 0, LogWitness: witness}}}}}
	}

	// The omission cannot obtain a verdict: the request requires the comparison, and the definition does not state it.
	_, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	// So is a comparison with another witness than the one the request names.
	d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(1), statement("other")}
	_, err = f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	d.Assertions = []*remotev1.ScenarioAssertion{producesAtLeast(1), statement("log")}
	if _, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)}); err != nil {
		t.Fatalf("the definition that states the comparison is accepted: %v", err)
	}

	start := func(key string) (string, string) {
		op, err := f.scenarios().CreateRun(f.h.principal(), &remotev1.CreateRunRequest{IdempotencyKey: key, Definition: d, Target: kfakeTarget(),
			RequiredFeatures: withContract(features), ActorBinding: &remotev1.ActorBinding{ClientProfile: "go-reader"}})
		if err != nil {
			t.Fatalf("creating the run: %v", err)
		}
		id := runIDOf(t, op)
		bootstrap := f.awaitPublished(t, id).GetBootstrapServers()[0]
		produce(t, bootstrap)
		// the plan's 100 ms window has passed on the host's clock, so a report is judged for what it says and not refused for being early
		outwait(110 * time.Millisecond)
		return id, bootstrap
	}
	signal := func(id string, reads ...*remotev1.ActorReadObservation) {
		t.Helper()
		if _, err := f.signal(actorSignal(id, &remotev1.ActorCompletionReport{Completed: ords(1, 2, 3), Actors: []*remotev1.ActorObservation{{Actor: "writer"}}, Reads: reads}, features...)); err != nil {
			t.Fatal(err)
		}
	}
	window := func(records []*remotev1.ActorObservedRecord, elapsed uint64) *remotev1.ActorReadObservation {
		return &remotev1.ActorReadObservation{Action: ord(2), Kind: remotev1.ActorReadKind_ACTOR_READ_KIND_READ_WINDOW, Isolation: committed, ElapsedMillis: elapsed, Records: records}
	}

	agreeing, bootstrap := start("c292-agrees")
	records, elapsed := readWindow(t, bootstrap, 150*time.Millisecond)
	signal(agreeing, window(records, elapsed))
	if got := f.awaitTerminal(t, agreeing); !isRunPass(got) {
		t.Fatalf("what the client read is what the complete independent log holds: %v", got)
	}

	differing, bootstrap := start("c292-differs")
	records, elapsed = readWindow(t, bootstrap, 150*time.Millisecond)
	other := "other"
	records[0].Value = &other
	signal(differing, window(records, elapsed))
	if got := f.awaitTerminal(t, differing); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a client read that differs from the independent log fails: %v", got)
	}

	silent, _ := start("c292-silent")
	signal(silent)
	if got := f.awaitTerminal(t, silent); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(got) {
		t.Fatalf("a window that is not reported is INVALID, never a pass: %v", got)
	}
}
