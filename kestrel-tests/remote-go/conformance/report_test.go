// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The run report rows of the shared contract (C103, C104, C137; D7-18, #205; ExportRunReport, formerly the evidence export): a real host, the real kfake sidecar and an
// unmodified Kafka client. The Java suite implements the same ids.

func (f *fixture) exportReport(id string, features ...string) (*remotev1.RunReportExport, error) {
	return f.scenarios().ExportRunReport(f.h.principal(), &remotev1.ExportRunReportRequest{RunId: id, RequiredFeatures: features})
}

func (f *fixture) mustExport(t *testing.T, id string) (*remotev1.RunReportExport, map[string]any) {
	t.Helper()
	export, err := f.exportReport(id)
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
	d.Steps = []*remotev1.ScenarioStep{
		witnessAfter("ends", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	d.Assertions = append(d.Assertions, stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))))
	done := f.runToEnd(t, "k1", d)
	if !isRunPass(done) {
		t.Fatalf("the run did not pass: %v", done)
	}
	first, doc := f.mustExport(t, f.createRun(t, "k1", d))
	if first.GetSchema() != "kestrel.run-report.v1" || doc["schema"] != "kestrel.run-report.v1" {
		t.Fatalf("the export names its schema: %v", doc)
	}
	outcome := doc["outcome"].(map[string]any)
	if outcome["kind"] != "PASSED" || len(outcome["verdictAssertions"].([]any)) != len(done.GetOutcome().GetAssertions()) {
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
	again, err := f.exportReport(f.createRun(t, "k1", d))
	if err != nil || !bytes.Equal(again.GetDocument(), first.GetDocument()) {
		t.Fatalf("the same bytes on every read: %v", err)
	}

	wrong := scenarioDefinition("c103b")
	wrong.Assertions = []*remotev1.ScenarioAssertion{countAssertion(i32p(0), countRequests, countExactly, u64p(5))}
	failed := f.runToEnd(t, "k2", wrong)
	_, failedDoc := f.mustExport(t, f.createRun(t, "k2", wrong))
	failedOutcome := failedDoc["outcome"].(map[string]any)
	if failed.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED || failedOutcome["kind"] != "FAILED" ||
		failedOutcome["verdictAssertions"].([]any)[0].(map[string]any)["passed"] != false {
		t.Fatalf("a failed run exports its failing assertion: %v", failedDoc)
	}

	wait := scenarioDefinition("c103c")
	wait.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	waiting := f.createRun(t, "k3", wait)
	f.awaitPublished(t, waiting)
	cancelled := f.cancelRun(t, waiting)
	_, cancelledDoc := f.mustExport(t, waiting)
	cancelledOutcome := cancelledDoc["outcome"].(map[string]any)
	if cancelled.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_CANCELLED || cancelledOutcome["kind"] != "CANCELLED" ||
		cancelledDoc["evidence"] != nil || len(cancelledOutcome["verdictAssertions"].([]any)) != 0 {
		t.Fatalf("a cancelled run exports no evidence and no verdict: %v", cancelledDoc)
	}
}

func TestC104_aRunThatIsNotTerminalExportsNothingAndSaysToRetryAnUnknownRunIsNotFoundAndAnUnknownFeatureIsRefusedBeforeAnythingIsRead(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c104")
	d.Steps = []*remotev1.ScenarioStep{
		startWorkloadStep(),
		awaitSignalStep("go"),
		awaitWorkloadStep(),
	}
	waiting := f.createRun(t, "k1", d)
	f.awaitPublished(t, waiting)

	_, err := f.exportReport(waiting)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_BUSY)
	if detail := errorDetail(err); detail == nil || !detail.GetRetryable() {
		t.Fatalf("a run that is still going says to retry: %v", err)
	}
	_, err = f.exportReport("run-nobody")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.exportReport(waiting, "scenario.report.v99")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	_, err = f.exportReport(waiting, "scenario.export.v1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED) // the feature of the export it replaced
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil || !contains(caps.GetSupportedFeatures(), "scenario.report.v1") || contains(caps.GetSupportedFeatures(), "scenario.export.v1") {
		t.Fatalf("the host advertises the report feature and not the export one: %v %v", caps.GetSupportedFeatures(), err)
	}
	f.cancelRun(t, waiting)
	if export, err := f.exportReport(waiting, "scenario.report.v1"); err != nil || export.GetSchema() != "kestrel.run-report.v1" {
		t.Fatalf("once it has ended it can be exported: %v", err)
	}
}

func TestC137_aReportStatesTheDefinitionAndExecutionProvenanceKeepsVerdictAndDiagnosticAssertionsApartSaysWhenEvidenceWasNotCompleteAndNeverCarriesASecretOrAWitnessValue(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c137")
	d.Steps = []*remotev1.ScenarioStep{
		witnessAfter("ends", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	d.Assertions = append(d.Assertions, stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))))
	op, err := f.createRunOn("k1", d, protectedTarget(t)) // TLS, SASL and endpoint settings: private configuration of the target
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, op)
	f.awaitPublished(t, id)
	f.cancelRun(t, id)
	done := f.awaitTerminal(t, id)

	export, doc := f.mustExport(t, id)
	text := string(export.GetDocument())
	provenance := doc["provenance"].(map[string]any)
	definition := provenance["definition"].(map[string]any)
	execution := provenance["execution"].(map[string]any)
	if definition["digest"] != done.GetProvenance().GetDigest() || definition["name"] != "c137" || definition["requiredCapabilities"] == nil {
		t.Fatalf("the report states the definition provenance of the run: %v vs %v", definition, done.GetProvenance())
	}
	// The version is the one the sidecar reported when the run created its backend (#525): it is not a value this test knows, but it is
	// there once the run is terminal, and never blank.
	if version, ok := execution["implementationVersion"].(string); execution["backend"] != "kfake" || !ok || version == "" {
		t.Fatalf("and the execution provenance, with the version the backend reported: %v", execution)
	}
	outcome := doc["outcome"].(map[string]any)
	if _, ok := outcome["verdictAssertions"]; !ok {
		t.Fatalf("verdict assertions are their own field: %v", outcome)
	}
	if _, ok := outcome["diagnosticAssertions"]; !ok {
		t.Fatalf("diagnostic assertions are their own field: %v", outcome)
	}
	if doc["evidenceScope"] != "summary" || doc["evidence"] != nil {
		t.Fatalf("a run that never judged a complete trace says it had no evidence, and the report says it is a summary: %v", doc)
	}
	for _, secretText := range []string{passwordSecret, "PRIVATE KEY", "BEGIN CERTIFICATE"} {
		if strings.Contains(text, secretText) {
			t.Fatalf("the report carries private configuration of the target (%s): %s", secretText, text)
		}
	}

	complete := scenarioDefinition("c137b")
	complete.Steps = []*remotev1.ScenarioStep{
		witnessAfter("ends", "t", 0),
		startWorkloadStep(),
		awaitWorkloadStep(),
	}
	complete.Assertions = append(complete.Assertions, stateInvariantAssertion("end of t-0", endOffsetInvariant("ends", "t", 0, stateEq, u64p(1))))
	ended := f.runToEnd(t, "k2", complete)
	_, completeDoc := f.mustExport(t, f.createRun(t, "k2", complete))
	if !isRunPass(ended) || completeDoc["evidenceScope"] != "summary" {
		t.Fatalf("a completed run reports as a summary: %v", completeDoc)
	}
	evidence := completeDoc["evidence"].(map[string]any)
	if evidence["witnessValues"] != "omitted" || !evidence["trace"].(map[string]any)["complete"].(bool) {
		t.Fatalf("evidence completeness and the absence of witness values are stated: %v", evidence)
	}
	if v := completeDoc["outcome"].(map[string]any)["verdictAssertions"].([]any); len(v) == 0 {
		t.Fatalf("a pass has its verdict: %v", completeDoc)
	}
}
