// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func readbackReport(isolation remotev1.ReadIsolation, values ...string) *remotev1.WorkloadReport {
	observation := &remotev1.ReadbackObservation{Phase: 0, Isolation: isolation}
	for i, value := range values {
		v := value
		observation.Records = append(observation.Records, &remotev1.ObservedRecord{Partition: 0, Offset: uint64(i), Value: &v})
	}
	return &remotev1.WorkloadReport{Readbacks: []*remotev1.ReadbackObservation{observation}}
}

// #455: a readback a definition declares is judged from what the workload reports it read, and is never a pass when omitted.
func TestC219_aDeclaredReadbackIsJudgedFromTheReportAndAnOmittedOneIsNeverAPass(t *testing.T) {
	f := newFixture(t)
	uncommitted := remotev1.ReadIsolation_READ_ISOLATION_READ_UNCOMMITTED
	declared := func(name string) *remotev1.ScenarioDefinition {
		d := scenarioDefinition(name)
		d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitWorkloadStep()}
		d.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_Readback{Readback: &remotev1.ReadbackAssertion{
			Phases: []*remotev1.ReadbackExpectation{{Phase: 0, Isolation: uncommitted, Records: []*remotev1.CatalogueExpectedRecord{
				{Partition: 0, Offset: 0, Value: "a"}, {Partition: 0, Offset: 1, Value: "b"}}}}}}}}
		return d
	}
	start := func(key, name string) (string, string) {
		id := f.createRun(t, key, declared(name))
		published := f.awaitPublished(t, id)
		bootstrap := published.GetBootstrapServers()[0]
		produce(t, bootstrap)
		return id, bootstrap
	}

	omitted, _ := start("k1", "c219a")
	f.signalWorkload(t, omitted)
	if got := f.awaitTerminal(t, omitted); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID || isRunPass(got) {
		t.Fatalf("a bare completion cannot establish the readback: INVALID, never a pass: %v", got)
	}

	matching, _ := start("k2", "c219b")
	if _, err := f.signalWithReport(matching, readbackReport(uncommitted, "a", "b", "later")); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, matching); !isRunPass(got) {
		t.Fatalf("a matching readback, with a record beyond the prefix, passes: %v", got)
	}

	differing, _ := start("k3", "c219c")
	if _, err := f.signalWithReport(differing, readbackReport(uncommitted, "a", "x")); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, differing); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a differing readback fails: %v", got)
	}

	wrongIsolation, _ := start("k4", "c219d")
	if _, err := f.signalWithReport(wrongIsolation, readbackReport(remotev1.ReadIsolation_READ_ISOLATION_READ_COMMITTED, "a", "b")); err != nil {
		t.Fatal(err)
	}
	if got := f.awaitTerminal(t, wrongIsolation); got.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED {
		t.Fatalf("a readback under another isolation fails: %v", got)
	}

	refused, _ := start("k5", "c219e")
	_, err := f.signalWithReport(refused, readbackReport(remotev1.ReadIsolation_READ_ISOLATION_UNSPECIFIED, "a", "b"))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	_, err = f.signalWithReport(refused, &remotev1.WorkloadReport{})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	if _, err := f.signalWithReport(refused, readbackReport(uncommitted, "a", "b")); err != nil {
		t.Fatalf("a refused report changed nothing, so a valid one is still accepted: %v", err)
	}
	if got := f.awaitTerminal(t, refused); !isRunPass(got) {
		t.Fatalf("the run passes with the valid readback: %v", got)
	}
}
