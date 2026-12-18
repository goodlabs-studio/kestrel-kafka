// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package quickstart

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"
)

// --8<-- [start:portable-recipe-test]
// Given a consumer-owned file, validate and execute it without using the built-in
// catalogue or changing the host. The same file is used by Java and real Kafka.
func TestQuickstartPortableRecipe_ExternalDefinition(t *testing.T) {
	// A dedicated host bounds retained evidence and avoids sharing a run registry
	// with unrelated acceptance tests. The wrong payload is an intentional flaw.
	options := map[string]string{}
	if executable := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); executable != "" {
		options["executable"] = executable
	}
	target := &remotev1.ExecutionTarget{Backend: "kfake", BackendOptions: options}
	t.Run("recovery", func(t *testing.T) { runPortableRecipe(t, target, "hello", true) })
	t.Run("wrong-record", func(t *testing.T) { runPortableRecipe(t, target, "wrong", false) })
}

func runPortableRecipe(t *testing.T, target *remotev1.ExecutionTarget, value string, pass bool) {
	t.Helper()
	text, err := os.ReadFile(filepath.Join("..", "contracts", "portable-record-recovery.textproto"))
	if err != nil {
		t.Fatal(err)
	}
	d := &remotev1.ScenarioDefinition{}
	if err := prototext.Unmarshal(text, d); err != nil {
		t.Fatal(err)
	}
	address, secret := startHost(t)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	scenarios := remotev1.NewScenariosClient(conn)
	features := []string{"scenario.v1", "scenario.composition.v1", "scenario.assert.exact-log.v1", "scenario.evidence.v1", "scenario.workload-checkpoint.v1", "scenario.explicit-workload.v1", "scenario.witness.v2"}
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+secret), 4*time.Minute)
	defer cancel()
	v, err := scenarios.ValidateScenario(ctx, &remotev1.ValidateScenarioRequest{Definition: d, RequiredFeatures: withContract(features)})
	if err != nil || v.GetDefinitionDigest() == "" {
		t.Fatalf("validating external recipe: %v %v", v, err)
	}
	if !slices.Contains(v.GetRequiredCapabilityIds(), "state.read.log") || !slices.Contains(v.GetRequiredCapabilityIds(), "fault.before-apply.disconnect.api-0") {
		t.Fatalf("definition did not derive the exact required capabilities: %v", v)
	}
	op, err := scenarios.CreateRun(ctx, &remotev1.CreateRunRequest{IdempotencyKey: "portable-recipe", Definition: d, Target: target, RequiredFeatures: withContract(features), EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
	if err != nil {
		t.Fatal(err)
	}
	if op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateRun().GetRunId() == "" {
		t.Fatalf("creating run: %v", op)
	}
	id := op.GetCreateRun().GetRunId()
	// The run's events are what to wait on: the endpoints announcement, then (below) the terminal event; no GetRun poll.
	syncFeatures := append(slices.Clone(features), "scenario.run-sync.v1", "scenario.signals.v1")
	events, err := scenarios.StreamRunEvents(ctx, &remotev1.StreamRunEventsRequest{RunId: id, RequiredFeatures: syncFeatures})
	if err != nil {
		t.Fatalf("streaming events: %v", err)
	}
	awaitEvent := func(wanted func(*remotev1.RunEvent) bool) *remotev1.RunEvent {
		for {
			event, err := events.Recv()
			if err != nil {
				t.Fatalf("events ended before the awaited one: %v", err)
			}
			if wanted(event) {
				return event
			}
			if event.GetTerminal() != nil {
				t.Fatalf("run ended before awaited boundary: %v", event.GetTerminal())
			}
		}
	}
	// The exclusive host owns cleanup even on assertion failure. The run is
	// never recreated on a missing acknowledgement or a failed assertion.
	published := awaitEvent(func(e *remotev1.RunEvent) bool { return e.GetEndpointsPublished() != nil }).GetEndpointsPublished()
	cl, err := kgo.NewClient(kgo.SeedBrokers(published.GetBootstrapServers()...), kgo.DefaultProduceTopic("t"), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.NoCompression()), kgo.RecordRetries(5), kgo.ProduceRequestTimeout(5*time.Second), kgo.RecordDeliveryTimeout(30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	ready := "ready"
	// Arrive and ask to be answered once the engine has granted resume: one call, no poll.
	answer, err := scenarios.SignalRun(ctx, &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: syncFeatures,
		Signal: &remotev1.SignalRunRequest_CheckpointArrival{CheckpointArrival: &remotev1.CheckpointArrival{Name: ready, AwaitResumeMillis: 60000}}})
	if err != nil {
		t.Fatal(err)
	}
	resumed := answer.GetRun()
	if resumed.GetState() == remotev1.RunState_RUN_STATE_TERMINAL || !slices.Contains(resumed.GetResumedWorkloadCheckpoints(), ready) {
		t.Fatalf("ended before ready resumed: %v", resumed)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte(value)}).FirstErr(); err != nil {
		t.Fatalf("native client did not recover: %v", err)
	}
	cl.Close()
	if _, err := scenarios.SignalRun(ctx, &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: syncFeatures,
		Signal: &remotev1.SignalRunRequest_BareCompletion{BareCompletion: &remotev1.BareCompletion{}}}); err != nil {
		t.Fatal(err)
	}
	awaitEvent(func(e *remotev1.RunEvent) bool { return e.GetTerminal() != nil })
	run, err := scenarios.GetRun(ctx, &remotev1.GetRunRequest{RunId: id, RequiredFeatures: features})
	if err != nil {
		t.Fatal(err)
	}
	want := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED
	if !pass {
		want = remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED
	}
	if run.GetOutcome().GetKind() != want || run.GetProvenance().GetDigest() != v.GetDefinitionDigest() || !run.GetEvidence().GetTrace().GetComplete() {
		t.Fatalf("unexpected verdict/provenance/trace: %v", run)
	}
	assertions := run.GetOutcome().GetAssertions()
	if len(assertions) != 3 {
		t.Fatalf("expected all three assertions: %v", assertions)
	}
	expected := map[string]bool{
		"fault-applied:consumer-disconnect=1": true,
		"request-observed:api-0>=2":           true,
		"exact-log:records":                   pass,
	}
	for _, a := range assertions {
		want, ok := expected[a.GetName()]
		if !ok || a.GetPassed() != want {
			t.Fatalf("unexpected or incorrect verdict assertion: %v", a)
		}
		delete(expected, a.GetName())
	}
	if len(expected) != 0 {
		t.Fatalf("missing verdict assertions: %v", expected)
	}
	// The negative control must actually find the named failing oracle; a
	// failure due to timeout, unsupported capability or cancellation is not detection.
	page, err := scenarios.ReadRunEvidence(ctx, &remotev1.ReadRunEvidenceRequest{RunId: id, RequiredFeatures: features})
	if err != nil || page.GetStatus() != remotev1.RunEvidenceStatus_RUN_EVIDENCE_STATUS_COMPLETE || page.GetProvenance().GetDigest() != v.GetDefinitionDigest() {
		t.Fatalf("retained evidence: %v %v", page, err)
	}
	t.Logf("portable definition=%s outcome=%s", v.GetDefinitionDigest(), want)
}

// --8<-- [end:portable-recipe-test]
