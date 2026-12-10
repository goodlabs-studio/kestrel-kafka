// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

//go:build managed

package conformance

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Managed reuse (#344) from a Go consumer: the host installs the optional Kafka client provider by an explicit launch argument,
// and the Go caller only lists the provider, takes a catalogue definition, preflights it, creates a managed run and observes it
// end. It runs no workload, signals nothing and implements no oracle: the verdict rests on the engine's independent witnesses of
// the real kfake sidecar. Opt-in (go test -tags managed, ./gradlew :kestrel-tests:remote-go:goTestManaged).
const (
	managedProviderClass = "studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider"
	managedFeature       = "scenario.managed-execution.v1"
	lostResponseRecipe   = "produce.before-apply-disconnect-idempotent"
)

func managedHost(t *testing.T) (*fixture, []string) {
	t.Helper()
	f := fixtureOn(startHost(t, "--managed-executor", managedProviderClass), secret())
	caps, err := f.clients.host.GetCapabilities(f.h.principal(), &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("capabilities: %v", err)
	}
	return f, caps.GetSupportedFeatures()
}

func (f *fixture) catalogueDefinition(t *testing.T, id, revision string, features []string) *remotev1.ScenarioDefinition {
	t.Helper()
	entry, err := remotev1.NewCatalogueClient(f.h.conn).InstantiateScenario(f.h.principal(),
		&remotev1.InstantiateScenarioRequest{Id: id, Revision: revision, RequiredFeatures: features})
	if err != nil {
		t.Fatalf("instantiating %s: %v", id, err)
	}
	return entry.GetDefinition()
}

func managedReference() *remotev1.ManagedExecutorReference {
	return &remotev1.ManagedExecutorReference{Id: "apache-kafka-java-client", Revision: "1"}
}

func TestManaged_aGoCallerReusesACatalogueScenarioWithoutImplementingAWorkload(t *testing.T) {
	f, features := managedHost(t)
	has := false
	for _, feature := range features {
		has = has || feature == managedFeature
	}
	if !has {
		t.Fatalf("a host that installed a provider advertises %s: %v", managedFeature, features)
	}
	listed, err := f.scenarios().ListManagedExecutors(f.h.principal(), &remotev1.ListManagedExecutorsRequest{RequiredFeatures: []string{managedFeature}})
	if err != nil || len(listed.GetExecutors()) != 1 || listed.GetExecutors()[0].GetReference().GetId() != managedReference().GetId() {
		t.Fatalf("the installed provider is listed by exact reference: %v %v", listed, err)
	}

	definition := f.catalogueDefinition(t, lostResponseRecipe, "2", features)
	preflight, err := f.scenarios().ValidateManagedRun(f.h.principal(), &remotev1.ValidateManagedRunRequest{
		Definition: definition, Target: kfakeTarget(), Executor: managedReference(), RequiredFeatures: features})
	if err != nil || preflight.GetReady() == nil {
		t.Fatalf("the plan is admitted for the provider: %v %v", preflight, err)
	}

	request := &remotev1.CreateManagedRunRequest{IdempotencyKey: "go-managed-1", Definition: definition, Target: kfakeTarget(),
		Executor: managedReference(), RequiredFeatures: features, EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL}
	op, err := f.scenarios().CreateManagedRun(f.h.principal(), request)
	if err != nil {
		t.Fatalf("creating the managed run: %v", err)
	}
	id := runIDOf(t, op)
	replay, err := f.scenarios().CreateManagedRun(f.h.principal(), request)
	if err != nil || replay.GetCreateRun().GetRunId() != id {
		t.Fatalf("a replay is the original operation, never a second run: %v %v", replay, err)
	}

	run := f.awaitTerminal(t, id)
	if !isRunPass(run) {
		t.Fatalf("every assertion of the managed run passes: %v", run.GetOutcome())
	}
	if len(run.GetBootstrapServers()) != 0 {
		t.Fatalf("the caller drives no workload, so no endpoint is published to it: %v", run.GetBootstrapServers())
	}
	if got := run.GetExecution().GetManagedExecutor().GetReference().GetId(); got != managedReference().GetId() {
		t.Fatalf("the provider that executed is part of the run's provenance: %q", got)
	}
	if run.GetActorReport() == nil || len(run.GetActorReport().GetCompletedActions()) != len(definition.GetActorWorkload().GetActions()) {
		t.Fatalf("the typed completion the provider produced is retained: %v", run.GetActorReport())
	}
	if run.GetEvidence() == nil {
		t.Fatalf("the verdict rests on a judged complete trace")
	}
	if _, err := f.scenarios().SignalWorkload(f.h.principal(), &remotev1.SignalWorkloadRequest{RunId: id}); err == nil {
		t.Fatalf("a managed run accepts no external signal")
	}
}

func TestManaged_aPlanTheProviderCannotExecuteIsUnsupportedNeverAPass(t *testing.T) {
	f, features := managedHost(t)
	definition := f.catalogueDefinition(t, "consumer.concurrent-produce-poll", "1", features)
	preflight, err := f.scenarios().ValidateManagedRun(f.h.principal(), &remotev1.ValidateManagedRunRequest{
		Definition: definition, Target: kfakeTarget(), Executor: managedReference(), RequiredFeatures: features})
	if err != nil || preflight.GetUnsupported() == nil || preflight.GetUnsupported().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
		t.Fatalf("a plan outside the provider's operations is refused at preflight: %v %v", preflight, err)
	}
	op, err := f.scenarios().CreateManagedRun(f.h.principal(), &remotev1.CreateManagedRunRequest{IdempotencyKey: "go-managed-unsupported",
		Definition: definition, Target: kfakeTarget(), Executor: managedReference(), RequiredFeatures: features})
	if err != nil {
		t.Fatalf("an admitted but unsupported plan is a terminal run, not a refusal: %v", err)
	}
	run := f.awaitTerminal(t, runIDOf(t, op))
	if run.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED || isRunPass(run) {
		t.Fatalf("the unsupported run is classified, never a pass: %v", run.GetOutcome())
	}
}

// Parity with the Java facade: a newly admitted native-transaction plan runs through the same provider over the remote host,
// and its verdict rests on the host's independent witnesses, not on anything the Go caller or the provider reports.
func TestManaged_aNativeTransactionPlanPassesThroughTheRemoteHost(t *testing.T) {
	f, features := managedHost(t)
	definition := f.catalogueDefinition(t, "transaction.end-commit-response-loss", "2", features)
	preflight, err := f.scenarios().ValidateManagedRun(f.h.principal(), &remotev1.ValidateManagedRunRequest{
		Definition: definition, Target: kfakeTarget(), Executor: managedReference(), RequiredFeatures: features})
	if err != nil || preflight.GetReady() == nil {
		t.Fatalf("the transaction plan is admitted for the provider: %v %v", preflight, err)
	}
	op, err := f.scenarios().CreateManagedRun(f.h.principal(), &remotev1.CreateManagedRunRequest{IdempotencyKey: "go-managed-txn",
		Definition: definition, Target: kfakeTarget(), Executor: managedReference(), RequiredFeatures: features,
		EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
	if err != nil {
		t.Fatalf("creating the managed run: %v", err)
	}
	run := f.awaitTerminal(t, runIDOf(t, op))
	if !isRunPass(run) {
		t.Fatalf("every assertion of the managed transaction run passes: %v", run.GetOutcome())
	}
	if run.GetEvidence() == nil {
		t.Fatalf("the verdict rests on a judged complete trace")
	}
}
