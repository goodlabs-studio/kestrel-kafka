package conformance

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The evidence export rows of the shared contract (C103, C104; D7-18, Proposed): a real host, the real kfake sidecar and an
// unmodified Kafka client. The Java suite implements the same ids.

func (f *fixture) exportEvidence(id string, features ...string) (*remotev1.RunEvidenceExport, error) {
	return f.scenarios().ExportRunEvidence(f.h.principal(), &remotev1.ExportRunEvidenceRequest{RunId: id, RequiredFeatures: features})
}

func (f *fixture) mustExport(t *testing.T, id string) (*remotev1.RunEvidenceExport, map[string]any) {
	t.Helper()
	export, err := f.exportEvidence(id)
	if err != nil {
		t.Fatalf("exporting the evidence of %s: %v", id, err)
	}
	var doc map[string]any
	if err := json.Unmarshal(export.GetDocument(), &doc); err != nil {
		t.Fatalf("the export is not JSON: %v\n%s", err, export.GetDocument())
	}
	return export, doc
}

func TestC103_aTerminalRunExportsItsEvidenceAsOneDeterministicDocumentThatAgreesWithTheRunAndStatesWhatItDidNotKnow(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c103")
	d.Steps = []*remotev1.ScenarioStep{witnessAfter("ends", "t", 0)}
	d.Assertions = append(d.Assertions, stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))))
	done := f.runToEnd(t, "k1", d)
	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	first, doc := f.mustExport(t, f.createRun(t, "k1", d))
	if first.GetSchema() != "kestrel.evidence.v1" || doc["schema"] != "kestrel.evidence.v1" {
		t.Fatalf("the export names its schema: %v", doc)
	}
	outcome := doc["outcome"].(map[string]any)
	if outcome["kind"] != "PASSED" || len(outcome["assertions"].([]any)) != len(done.GetOutcome().GetAssertions()) {
		t.Fatalf("the export agrees with the run's outcome and assertions: %v vs %v", outcome, done.GetOutcome())
	}
	steps := doc["steps"].([]any)
	if len(steps) != len(done.GetSteps()) || steps[0].(map[string]any)["status"] != "COMPLETED" {
		t.Fatalf("the export agrees with the run's steps: %v vs %v", steps, done.GetSteps())
	}
	evidence := doc["evidence"].(map[string]any)
	witnesses := evidence["witnesses"].([]any)
	if !evidence["trace"].(map[string]any)["complete"].(bool) || len(witnesses) != 1 || witnesses[0].(map[string]any)["answer"] != "present" ||
		witnesses[0].(map[string]any)["provenance"] == "" {
		t.Fatalf("the export carries the trace and witness summary with provenance: %v", evidence)
	}
	text := string(first.GetDocument())
	for _, value := range []string{"highWatermark", "high_watermark", "logStart"} {
		if strings.Contains(text, value) {
			t.Fatalf("a summary, never a witness value (%s): %s", value, text)
		}
	}
	again, err := f.exportEvidence(f.createRun(t, "k1", d))
	if err != nil || !bytes.Equal(again.GetDocument(), first.GetDocument()) {
		t.Fatalf("the same bytes on every read: %v", err)
	}

	wrong := scenarioDefinition("c103b")
	wrong.Assertions = []*remotev1.ScenarioAssertion{countAssertion(i32p(0), countRequests, countExactly, u64p(5))}
	failed := f.runToEnd(t, "k2", wrong)
	_, failedDoc := f.mustExport(t, f.createRun(t, "k2", wrong))
	failedOutcome := failedDoc["outcome"].(map[string]any)
	if failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || failedOutcome["kind"] != "FAILED" ||
		failedOutcome["assertions"].([]any)[0].(map[string]any)["passed"] != false {
		t.Fatalf("a failed run exports its failing assertion: %v", failedDoc)
	}

	wait := scenarioDefinition("c103c")
	wait.Steps = []*remotev1.ScenarioStep{awaitSignalStep("go")}
	waiting := f.createRun(t, "k3", wait)
	f.awaitPublished(t, waiting)
	cancelled := f.cancelRun(t, waiting)
	_, cancelledDoc := f.mustExport(t, waiting)
	cancelledOutcome := cancelledDoc["outcome"].(map[string]any)
	if cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED || cancelledOutcome["kind"] != "CANCELLED" ||
		cancelledDoc["evidence"] != nil || len(cancelledOutcome["assertions"].([]any)) != 0 {
		t.Fatalf("a cancelled run exports no evidence and no verdict: %v", cancelledDoc)
	}
}

func TestC104_aRunThatIsNotTerminalExportsNothingAndSaysToRetryAnUnknownRunIsNotFoundAndAnUnknownFeatureIsRefusedBeforeAnythingIsRead(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c104")
	d.Steps = []*remotev1.ScenarioStep{awaitSignalStep("go")}
	waiting := f.createRun(t, "k1", d)
	f.awaitPublished(t, waiting)

	_, err := f.exportEvidence(waiting)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_BUSY)
	if detail := errorDetail(err); detail == nil || !detail.GetRetryable() {
		t.Fatalf("a run that is still going says to retry: %v", err)
	}
	_, err = f.exportEvidence("run-nobody")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.exportEvidence(waiting, "scenario.export.v99")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	f.cancelRun(t, waiting)
	if export, err := f.exportEvidence(waiting); err != nil || export.GetSchema() != "kestrel.evidence.v1" {
		t.Fatalf("once it has ended it can be exported: %v", err)
	}
}
