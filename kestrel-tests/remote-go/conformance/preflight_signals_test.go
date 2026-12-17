// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Rows C227 to C234 (#525, S4): the structured read-only preflight (PreflightRun, feature scenario.preflight.v1), the typed signal
// (SignalRun, feature scenario.signals.v1), the lane separation that keeps an old host from ignoring a mode, and the reconciliation of
// every mutation after a lost response. The Java suite implements the same ids over a scripted backend. The parts of C229, C233 and
// C234 that need an installed managed provider (an unknown executor, a key reused across the lanes) run in managed_test.go, whose host
// installs the optional Kafka provider; this suite's ordinary host has none, which is what the lane-safety row asserts.

const preflightFeature = "scenario.preflight.v1"

func externalPreflight(d *remotev1.ScenarioDefinition, features []string) *remotev1.PreflightRunRequest {
	return &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
		Binding: &remotev1.PreflightRunRequest_External{External: &remotev1.ActorBinding{}}}
}

// canProceed is the fail-closed remote admit check: only ESTABLISHED or UNDETERMINABLE may proceed.
func canProceed(status remotev1.PreflightStatus) bool {
	switch status {
	case remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED, remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE:
		return true
	default:
		return false
	}
}

func TestCanProceedAcceptsOnlyEstablishedAndUndeterminable(t *testing.T) {
	if !canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED) {
		t.Fatal("ESTABLISHED may proceed")
	}
	if !canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE) {
		t.Fatal("UNDETERMINABLE may proceed")
	}
	if canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED) {
		t.Fatal("REFUSED must not proceed")
	}
	if canProceed(remotev1.PreflightStatus_PREFLIGHT_STATUS_UNSPECIFIED) {
		t.Fatal("UNSPECIFIED must not proceed (fail closed)")
	}
	if canProceed(remotev1.PreflightStatus(99)) {
		t.Fatal("an unrecognized status must not proceed (fail closed)")
	}
}

func checkOf(t *testing.T, r *remotev1.PreflightRunResponse, part remotev1.PreflightPart) *remotev1.PreflightCheck {
	t.Helper()
	for _, c := range r.GetChecks() {
		if c.GetPart() == part {
			return c
		}
	}
	t.Fatalf("the answer has no %v check: %v", part, r)
	return nil
}

func armingWith(name string, code int32) *remotev1.ScenarioDefinition {
	d := scenarioDefinition(name)
	rule := returnsError("r1")
	rule.Action = &remotev1.FaultAction{Kind: &remotev1.FaultAction_ReturnError{ReturnError: &remotev1.ReturnErrorAction{ErrorCode: &code}}}
	d.Steps = []*remotev1.ScenarioStep{{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: rule}}}, startWorkloadStep(), awaitWorkloadStep()}
	return d
}

func TestC227_aRunIsJudgedBeforeItExistsPartByPartWithStatusDiagnosticsAndTheFeaturesItNeedsAndNothingIsStartedOrRecorded(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	d := scenarioDefinition("c227")
	structural, err := f.scenarios().PreflightRun(f.h.principal(), externalPreflight(d, features))
	if err != nil {
		t.Fatal(err)
	}
	if structural.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE || structural.GetDepth() != remotev1.PreflightDepth_PREFLIGHT_DEPTH_STRUCTURAL {
		t.Fatalf("structural depth never establishes the target (no target was sent): %v", structural)
	}
	var parts []remotev1.PreflightPart
	for _, c := range structural.GetChecks() {
		parts = append(parts, c.GetPart())
	}
	if !slices.Equal(parts, []remotev1.PreflightPart{remotev1.PreflightPart_PREFLIGHT_PART_DEFINITION, remotev1.PreflightPart_PREFLIGHT_PART_BINDING,
		remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR, remotev1.PreflightPart_PREFLIGHT_PART_TARGET}) {
		t.Fatalf("one check per part, in judging order: %v", parts)
	}
	for _, part := range []remotev1.PreflightPart{remotev1.PreflightPart_PREFLIGHT_PART_DEFINITION, remotev1.PreflightPart_PREFLIGHT_PART_BINDING, remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR} {
		if c := checkOf(t, structural, part); c.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED || len(c.GetDiagnostics()) != 0 {
			t.Fatalf("definition, binding and executor are established with nothing to say: %v", c)
		}
	}
	target := checkOf(t, structural, remotev1.PreflightPart_PREFLIGHT_PART_TARGET)
	if target.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE || len(target.GetDiagnostics()) != 1 || target.GetDiagnostics()[0].GetCode() != "target.not-asked" {
		t.Fatalf("the target was not asked: %v", target)
	}
	if structural.GetRefusal() != nil {
		t.Fatalf("an undeterminable structural request has no refusal outcome: %v", structural)
	}
	validated, err := f.scenarios().ValidateScenario(f.h.principal(), &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
	if err != nil {
		t.Fatal(err)
	}
	if structural.GetInspection().GetDefinitionDigest() == "" || structural.GetInspection().GetDefinitionDigest() != validated.GetDefinitionDigest() ||
		!slices.Equal(structural.GetRequiredFeatureIds(), validated.GetRequiredFeatureIds()) {
		t.Fatalf("the digest a run of it would report and the features it needs: %v %v", structural, validated)
	}

	// A well-formed request that does not fit is a normal answer naming the part: a declared workload with nothing to perform it.
	none, err := f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
		Binding: &remotev1.PreflightRunRequest_None{None: &emptypb.Empty{}}})
	if err != nil {
		t.Fatal(err)
	}
	binding := checkOf(t, none, remotev1.PreflightPart_PREFLIGHT_PART_BINDING)
	if none.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || none.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID ||
		binding.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || len(binding.GetDiagnostics()) != 1 ||
		binding.GetDiagnostics()[0].GetCode() != "binding.workload-required" || binding.GetDiagnostics()[0].GetSeverity() != remotev1.PreflightSeverity_PREFLIGHT_SEVERITY_ERROR {
		t.Fatalf("the binding part is refused with a stable code: %v", none)
	}
	if checkOf(t, none, remotev1.PreflightPart_PREFLIGHT_PART_DEFINITION).GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the definition itself is fine: %v", none)
	}
	for _, later := range []remotev1.PreflightPart{remotev1.PreflightPart_PREFLIGHT_PART_EXECUTOR, remotev1.PreflightPart_PREFLIGHT_PART_TARGET} {
		if checkOf(t, none, later).GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
			t.Fatalf("not evaluated after a refusal: %v", none)
		}
	}
	// A read: the same question answers the same, and it left no run behind to find.
	again, err := f.scenarios().PreflightRun(f.h.principal(), externalPreflight(d, features))
	if err != nil || !proto.Equal(again, structural) {
		t.Fatalf("a preflight changes nothing: %v %v", again, err)
	}
}

func TestC228_aPreflightWithATargetAsksTheActualBackendRegistryAndTheBackendsStaticAnswerAndNeverOpensAClusterOrClaimsQualification(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	// kfake answers a Produce error with code 10 and not with code 99: the definition needing the second is Unsupported at PREFLIGHT
	// naming the capability, and a run for it ends exactly so; the one needing the first is established, never qualified.
	lacking := externalPreflight(armingWith("c228", 99), features)
	lacking.Target = kfakeTarget()
	refused, err := f.scenarios().PreflightRun(f.h.principal(), lacking)
	if err != nil {
		t.Fatal(err)
	}
	target := checkOf(t, refused, remotev1.PreflightPart_PREFLIGHT_PART_TARGET)
	if refused.GetDepth() != remotev1.PreflightDepth_PREFLIGHT_DEPTH_TARGET || refused.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED ||
		target.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || target.GetDiagnostics()[0].GetCode() != "target.capability-missing" ||
		!contains(target.GetDiagnostics()[0].GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-99") {
		t.Fatalf("the backend's static answer is the refusal, naming what it lacks: %v", refused)
	}
	if refused.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || refused.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT ||
		!contains(refused.GetRefusal().GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-99") {
		t.Fatalf("Unsupported at PREFLIGHT, the answer a run for it ends with: %v", refused)
	}
	ended := f.awaitTerminal(t, f.createRun(t, "k1", armingWith("c228", 99)))
	if ended.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || len(ended.GetBootstrapServers()) != 0 ||
		!contains(ended.GetOutcome().GetMissingCapabilityIds(), "fault.before-apply.error.api-0.code-99") {
		t.Fatalf("a run ends as the preflight said, with no cluster: %v", ended)
	}

	capable := externalPreflight(armingWith("c228b", 10), features)
	capable.Target = kfakeTarget()
	established, err := f.scenarios().PreflightRun(f.h.principal(), capable)
	if err != nil {
		t.Fatal(err)
	}
	notice := checkOf(t, established, remotev1.PreflightPart_PREFLIGHT_PART_TARGET).GetDiagnostics()
	if established.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED || len(notice) != 1 || notice[0].GetCode() != "target.static-only" ||
		notice[0].GetSeverity() != remotev1.PreflightSeverity_PREFLIGHT_SEVERITY_NOTICE {
		t.Fatalf("established, with the notice that only the static answer was asked: %v", established)
	}

	// A backend nobody registered is the registry's answer, in the target part.
	unknown := externalPreflight(scenarioDefinition("c228c"), features)
	unknown.Target = &remotev1.ExecutionTarget{Backend: "no-such-backend"}
	answer, err := f.scenarios().PreflightRun(f.h.principal(), unknown)
	if err != nil {
		t.Fatal(err)
	}
	if answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || answer.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID ||
		checkOf(t, answer, remotev1.PreflightPart_PREFLIGHT_PART_TARGET).GetDiagnostics()[0].GetCode() != "target.backend-unknown" {
		t.Fatalf("an unregistered backend is invalid in the target part: %v", answer)
	}
	// A request already refused before its target is not sent to a backend: its target part is not evaluated.
	none := &remotev1.PreflightRunRequest{Definition: scenarioDefinition("c228d"), RequiredFeatures: withContract(features), Target: kfakeTarget(),
		Binding: &remotev1.PreflightRunRequest_None{None: &emptypb.Empty{}}}
	skipped, err := f.scenarios().PreflightRun(f.h.principal(), none)
	if err != nil || checkOf(t, skipped, remotev1.PreflightPart_PREFLIGHT_PART_TARGET).GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_UNDETERMINABLE {
		t.Fatalf("the target is judged only when everything before it stands: %v %v", skipped, err)
	}
}

func TestC229_aPreflightIsRefusedBeforeItAnswersWhenItNamesNoBindingCannotBeDecodedOrDoesNotAskForTheFeatureAndAnUnknownExecutorIsNotFound(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	d := scenarioDefinition("c229")
	_, err := f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features)})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT) // there is no default lane
	_, err = f.scenarios().PreflightRun(f.h.principal(), externalPreflight(&remotev1.ScenarioDefinition{}, features))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT) // as ValidateScenario refuses it
	_, err = f.scenarios().PreflightRun(f.h.principal(), externalPreflight(d, nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED) // the preflight is asked for by name
	stated := scenarioDefinition("c229b")
	stated.StatedCapabilityIds = []string{"a.capability"}
	_, err = f.scenarios().PreflightRun(f.h.principal(), externalPreflight(stated, []string{preflightFeature}))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED) // an extension the definition needs and the request does not list
	_, err = f.scenarios().PreflightRun(f.h.principal(), &remotev1.PreflightRunRequest{Definition: d, RequiredFeatures: withContract(features),
		Binding: &remotev1.PreflightRunRequest_ManagedExecutor{ManagedExecutor: &remotev1.ManagedExecutorReference{Id: "no-such", Revision: "1"}}})
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED) // this host has no installed provider, so it does not offer the managed lane
}

func TestC230_aSignalIsExactlyOneVariantAndNoneIsNeverTheWorkloadHavingFinishedAndEveryVariantStatesItsOwnLegalityAndRefusalChangesNothing(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c230")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitSignalStep("go"), awaitWorkloadStep()}
	id := f.createRun(t, "k1", d)
	f.awaitPublished(t, id)
	before := f.getRun(t, id)
	refused := []*remotev1.SignalRunRequest{
		signalOf(id),
		barrierSignal(id, "nope"),
		barrierSignal(id, ""),
		arrivalSignal(id, "", nil, 0),
		arrivalSignal(id, "unknown", nil, 0),
		{RunId: id, RequiredFeatures: []string{signalsFeature}, Signal: &remotev1.SignalRunRequest_UntypedCompletion{UntypedCompletion: &remotev1.UntypedCompletion{}}},
		untypedSignal(id, &remotev1.WorkloadReport{}),
		untypedSignal(id, workloadReport("a", 1)),
		actorSignal(id, &remotev1.ActorCompletionReport{Completed: ords(1)}, "scenario.actor-report.v1"),
		{RunId: id, RequiredFeatures: []string{signalsFeature, "scenario.actor-report.v1"}, Signal: &remotev1.SignalRunRequest_ActorCompletion{ActorCompletion: &remotev1.ActorCompletion{}}},
	}
	for _, request := range refused {
		_, err := f.signal(request)
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	}
	if after := f.getRun(t, id); !proto.Equal(before, after) {
		t.Fatalf("every refusal changed nothing: %v then %v", before, after)
	}
	f.cancelRun(t, id)

	// A run with no external workload accepts no signal at all.
	idle := scenarioDefinition("c230c")
	idle.Workload = noWorkload()
	idle.Steps = nil
	_, err := f.signal(bareSignal(f.createRun(t, "k2", idle)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
}

func TestC231_aSignalSaysWhetherItChangedTheRunAndEveryVariantIsAdmittedOnceAndAnExactReplayIsReplayedAndChangesNothing(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c231")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("cp"), resumeStep("cp"), awaitSignalStep("go"), awaitWorkloadStep()}
	id := f.createRun(t, "k1", d)
	published := f.awaitPublished(t, id)
	admitted, replayed := remotev1.SignalDisposition_SIGNAL_DISPOSITION_ADMITTED, remotev1.SignalDisposition_SIGNAL_DISPOSITION_REPLAYED
	arrival := arrivalSignal(id, "cp", nil, 60000)
	first, err := f.scenarios().SignalRun(f.h.principal(), arrival)
	if err != nil || first.GetDisposition() != admitted || !slices.Equal(first.GetRun().GetResumedWorkloadCheckpoints(), []string{"cp"}) {
		t.Fatalf("the arrival is admitted and answered once resume is granted: %v %v", first, err)
	}
	if got := f.signalDisposition(t, arrival); got != replayed {
		t.Fatalf("a checkpoint arrival replayed is a replay: %v", got)
	}
	barrier := barrierSignal(id, "go")
	if got := f.signalDisposition(t, barrier); got != admitted {
		t.Fatalf("a barrier is admitted once: %v", got)
	}
	if got := f.signalDisposition(t, barrier); got != replayed {
		t.Fatalf("and given once and for good: %v", got)
	}
	produce(t, published.GetBootstrapServers()[0])
	bare := bareSignal(id)
	if f.signalDisposition(t, bare) != admitted || f.signalDisposition(t, bare) != replayed {
		t.Fatalf("a bare completion is admitted once and replayed after")
	}
	done := f.awaitTerminal(t, id)
	if !isRunPass(done) {
		t.Fatalf("the run passes: %v", done)
	}
	// After the run ended every one of them is still a replay that returns the run unchanged, so a lost response is always reconcilable.
	for _, late := range []*remotev1.SignalRunRequest{arrival, barrier, bare} {
		response, err := f.scenarios().SignalRun(f.h.principal(), late)
		if err != nil || response.GetDisposition() != replayed || !proto.Equal(response.GetRun(), done) {
			t.Fatalf("a replay after the end returns the terminal run unchanged: %v %v", response, err)
		}
	}

	// An untyped completion: the first report is admitted, the same one is a replay and a different one already exists.
	reading := scenarioDefinition("c231b")
	reading.Steps = []*remotev1.ScenarioStep{{Kind: &remotev1.ScenarioStep_Arm{Arm: &remotev1.ArmStep{Rule: returnsError("r1")}}}, startWorkloadStep(), awaitWorkloadStep()}
	reading.Assertions = []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_FaultEffectiveness{FaultEffectiveness: &remotev1.FaultEffectivenessAssertion{Rules: []string{"r1"}}}}}
	reported := f.createRun(t, "k2", reading)
	f.awaitPublished(t, reported)
	untyped := untypedSignal(reported, workloadReport("a", 2))
	if f.signalDisposition(t, untyped) != admitted || f.signalDisposition(t, untyped) != replayed {
		t.Fatalf("an untyped completion is admitted once and replayed after")
	}
	f.awaitTerminal(t, reported)
	_, err = f.signal(untypedSignal(reported, workloadReport("a", 3)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_ALREADY_EXISTS)
}

func TestC232_aSignalThatDoesNotAskForTheFeatureIsUnsupportedAndTheOldRpcsNoLongerExistSoAnOldShapedCallCanNeverBeReadAsAFinalSignal(t *testing.T) {
	f := newFixture(t)
	id := f.createRun(t, "k1", scenarioDefinition("c232"))
	f.awaitPublished(t, id)
	before := f.getRun(t, id)
	_, err := f.signal(withoutSignals(bareSignal(id)))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	// The names of the two replaced calls are gone: a client built against the old schema is answered UNIMPLEMENTED, never a different
	// meaning for the same bytes (an empty old request meant "the workload has finished").
	for _, gone := range []string{"SignalWorkload", "ValidateManagedRun"} {
		err := f.h.conn.Invoke(f.h.principal(), "/kestrel.remote.v1.Scenarios/"+gone, &emptypb.Empty{}, &emptypb.Empty{})
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("%s no longer exists on this host: %v", gone, err)
		}
	}
	if after := f.getRun(t, id); !proto.Equal(before, after) {
		t.Fatalf("a refused signal and an old-shaped call changed nothing: %v then %v", before, after)
	}
	f.cancelRun(t, id)
}

func TestC233_theLanesAreSeparateRpcsSoAHostWithoutTheManagedLaneRefusesItBeforeAnyRecordAndOneKeyIsNeverTwoRunsAcrossLanesAndAManagedRunTakesNoSignal(t *testing.T) {
	f := newFixture(t)
	features := f.hostFeatures(t)
	// This host installs no provider: the managed lane is another rpc, so it is refused UNSUPPORTED naming its feature before any record.
	managed := &remotev1.CreateManagedRunRequest{IdempotencyKey: "lane-1", Definition: scenarioDefinition("c233"), Target: kfakeTarget(),
		Executor: &remotev1.ManagedExecutorReference{Id: "no-such", Revision: "1"}, RequiredFeatures: withContract(features)}
	_, err := f.scenarios().CreateManagedRun(f.h.principal(), managed)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_UNSUPPORTED)
	if got := errorDetail(err).GetMissingCapabilityIds(); !contains(got, "scenario.managed-execution.v1") {
		t.Fatalf("the refusal names the lane's feature: %v", got)
	}
	// Nothing was recorded under the key: the same key creates an external run that no managed record shadows.
	if _, err := f.getRunCreation(f.h.principal(), "lane-1"); err == nil {
		t.Fatalf("a refused creation recorded nothing")
	}
	id := f.createRun(t, "lane-1", scenarioDefinition("c233"))
	if replay := f.createRun(t, "lane-1", scenarioDefinition("c233")); replay != id {
		t.Fatalf("a replay on the same lane is the same run: %v %v", id, replay)
	}
	// Cross-lane conflicts with an installed provider run in managed_test.go.
	f.cancelRun(t, id)
}

func TestC234_everyMutationAfterALostResponseIsReconciledWithoutADuplicateEffectCreationsByTheirKeysAndSignalsByTheirDisposition(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c234")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), awaitSignalStep("go"), awaitWorkloadStep()}
	first, err := f.createRunRaw("m-1", d)
	if err != nil {
		t.Fatal(err)
	}
	id := runIDOf(t, first)
	// The response was lost: the caller replays the same key and gets the recorded operation, one run.
	for attempt := 0; attempt < 2; attempt++ {
		replay, err := f.createRunRaw("m-1", d)
		if err != nil || !proto.Equal(replay, first) {
			t.Fatalf("a replay is the recorded operation: %v %v", replay, err)
		}
	}
	// Or it reads the creation back by its scope, which never creates, reruns or evicts.
	read, err := f.getRunCreation(f.h.principal(), "m-1")
	if err != nil || !proto.Equal(read, first) {
		t.Fatalf("the creation is read back by its scope: %v %v", read, err)
	}
	// The same key for a different request is a conflict, never a second run.
	other := scenarioDefinition("c234-other")
	_, err = f.createRunRaw("m-1", other)
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)

	published := f.awaitPublished(t, id)
	produce(t, published.GetBootstrapServers()[0])
	barrier := barrierSignal(id, "go")
	if f.signalDisposition(t, barrier) != remotev1.SignalDisposition_SIGNAL_DISPOSITION_ADMITTED {
		t.Fatalf("the barrier is admitted")
	}
	complete := bareSignal(id)
	if f.signalDisposition(t, complete) != remotev1.SignalDisposition_SIGNAL_DISPOSITION_ADMITTED {
		t.Fatalf("the completion is admitted")
	}
	done := f.awaitTerminal(t, id)
	// Each signal replayed after its response was lost says so and returns the run as it stands.
	for attempt := 0; attempt < 2; attempt++ {
		for _, lost := range []*remotev1.SignalRunRequest{barrier, complete} {
			response, err := f.scenarios().SignalRun(f.h.principal(), lost)
			if err != nil || response.GetDisposition() != remotev1.SignalDisposition_SIGNAL_DISPOSITION_REPLAYED || !proto.Equal(response.GetRun(), done) {
				t.Fatalf("a replayed signal is a replay and changes nothing: %v %v", response, err)
			}
		}
	}
	if !isRunPass(done) {
		t.Fatalf("a run reconciled after lost responses is judged once: %v", done)
	}
}

func TestC235_identicalSignalsSentTogetherAdmitExactlyOneAndEveryOtherIsAReplayWithNoDuplicatedEffect(t *testing.T) {
	f := newFixture(t)
	d := scenarioDefinition("c235")
	d.Steps = []*remotev1.ScenarioStep{startWorkloadStep(), checkpointStep("cp"), resumeStep("cp"), awaitSignalStep("go"), awaitWorkloadStep()}
	id := f.createRun(t, "k1", d)
	published := f.awaitPublished(t, id)
	produce(t, published.GetBootstrapServers()[0])
	for _, signal := range []*remotev1.SignalRunRequest{arrivalSignal(id, "cp", nil, 0), barrierSignal(id, "go"), bareSignal(id)} {
		const callers = 8
		start := make(chan struct{}) // every caller is released together, on this explicit state and not after a pause
		results := make(chan remotev1.SignalDisposition, callers)
		for i := 0; i < callers; i++ {
			go func() {
				<-start
				response, err := f.scenarios().SignalRun(f.h.principal(), signal)
				if err != nil {
					t.Error(err)
				}
				results <- response.GetDisposition()
			}()
		}
		close(start)
		admitted, replayed := 0, 0
		for i := 0; i < callers; i++ {
			switch <-results {
			case remotev1.SignalDisposition_SIGNAL_DISPOSITION_ADMITTED:
				admitted++
			case remotev1.SignalDisposition_SIGNAL_DISPOSITION_REPLAYED:
				replayed++
			}
		}
		if admitted != 1 || replayed != callers-1 {
			t.Fatalf("exactly one caller changed the run: %d admitted, %d replayed", admitted, replayed)
		}
		if signal.GetCheckpointArrival() != nil {
			f.awaitRun(t, id, func(r *remotev1.Run) bool { return slices.Contains(r.GetResumedWorkloadCheckpoints(), "cp") })
		}
	}
	if !isRunPass(f.awaitTerminal(t, id)) {
		t.Fatalf("the run passes")
	}
	events, err := f.streamRun(t, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	var barriers, completions int
	for _, e := range events {
		if e.GetBarrierSignalled() != nil {
			barriers++
		}
		if e.GetCompletionAccepted() != nil {
			completions++
		}
	}
	if barriers != 1 || completions != 1 {
		t.Fatalf("no effect was duplicated: %d barrier events, %d completion events", barriers, completions)
	}
}
