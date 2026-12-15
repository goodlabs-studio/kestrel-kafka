// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

//go:build managed

package workflows

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Workflow W1r, "reuse a catalogue experiment", remote and managed (consolidation design 14.1). A consumer that has no client code to test yet, or wants
// the standard experiment's verdict first, selects an exact catalogue revision, asks the host whether its optional Kafka client executor can perform
// the complete plan, creates the managed run and reads the verdict. It writes no workload, signals nothing and implements no oracle: the verdict rests
// on what the host witnessed on the cluster. The host installs the executor by an explicit launch argument; nothing is discovered.
// Opt-in (go test -tags managed): the host needs the optional executor on its classpath (./gradlew :kestrel-tests:remote-go:goTestManaged).
const managedExecutorProvider = "studio.goodlabs.kafka.kestrel.adapters.kafkaactors.KafkaActorExecutorProvider"

func TestWorkflowManaged_AConsumerReusesACatalogueExperimentWithoutWritingAWorkload(t *testing.T) {
	s := connect(t, "--managed-executor", managedExecutorProvider)
	// --8<-- [start:managed-remote]
	executor := &remotev1.ManagedExecutorReference{Id: "apache-kafka-java-client", Revision: "1"}
	d := s.instantiate(t, idempotentProduce) // an exact revision of the catalogue: nothing is provisioned yet

	// Ask the host, part by part, whether the executor can perform the complete plan on the target. A refusal is UNSUPPORTED here, never later.
	pre, err := s.scenarios.PreflightRun(s.ctx, &remotev1.PreflightRunRequest{Definition: d, Target: target(), RequiredFeatures: s.features(t),
		Binding: &remotev1.PreflightRunRequest_ManagedExecutor{ManagedExecutor: executor}})
	if err != nil || pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the executor can perform the plan: %v %v", pre, err)
	}

	// Create the run and read its events to the end: the verdict is the run's outcome, and only PASSED is a pass.
	op, err := s.scenarios.CreateManagedRun(s.ctx, &remotev1.CreateManagedRunRequest{IdempotencyKey: "reuse-1", Definition: d, Target: target(),
		Executor: executor, RequiredFeatures: s.features(t), EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
	if err != nil || op.GetCreateRun().GetRunId() == "" {
		t.Fatalf("creating the managed run: %v %v", op, err)
	}
	result, _ := s.finish(t, op.GetCreateRun().GetRunId())
	// --8<-- [end:managed-remote]
	if !passed(result) {
		t.Fatalf("the experiment passes on the host's own witnesses: %v", result.GetOutcome())
	}
	if result.GetEvidence() == nil {
		t.Fatal("the verdict rests on a judged complete trace")
	}
	if got := result.GetExecution().GetManagedExecutor().GetReference().GetId(); got != executor.GetId() {
		t.Fatalf("the provenance names the executor that performed the plan: %q", got)
	}
	if len(result.GetBootstrapServers()) != 0 {
		t.Fatalf("the caller drives no workload, so no endpoint is published to it: %v", result.GetBootstrapServers())
	}
}
