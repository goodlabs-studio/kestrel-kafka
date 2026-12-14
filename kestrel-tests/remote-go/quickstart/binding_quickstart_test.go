// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package quickstart

import (
	"context"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	referencebinding "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// A consumer binds its own implementation (the reference order publisher: its own Kafka client and its own operations) to a catalogue experiment
// the host selects, with the session machinery that travels in the pinned distribution (bindingsession): the stream, the journal, the
// acknowledgements, reconnection, cancellation and cleanup are that package's, not this test's and not the product's. The isolated consumer
// acceptance (:kestrel-dist:acceptPinnedRemoteConsumer) runs this file in a module of its own whose `bindingsession` and `remotev1` are the copies
// the verified pin carries, and which holds nothing of the repository's test implementation of the session.
func TestQuickstart_aConsumerBindsItsOwnImplementationThroughTheSessionPackageOfThePin(t *testing.T) {
	address, secret := startHost(t)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, stop := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+secret), 5*time.Minute)
	defer stop()
	scenarios := remotev1.NewScenariosClient(conn)

	capabilities, err := remotev1.NewHostClient(conn).GetCapabilities(ctx, &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("capabilities: %v", err)
	}
	features := withContract(capabilities.GetSupportedFeatures())
	entry, err := remotev1.NewCatalogueClient(conn).InstantiateScenario(ctx, &remotev1.InstantiateScenarioRequest{
		Id: "produce.before-apply-disconnect-idempotent", Revision: "4", RequiredFeatures: features})
	if err != nil {
		t.Fatalf("instantiating the experiment: %v", err)
	}
	options := map[string]string{}
	if executable := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); executable != "" {
		options["executable"] = executable
	}
	target := &remotev1.ExecutionTarget{Backend: "kfake", BackendOptions: options}

	binding := referencebinding.NewOrderPublisher(true).Binding()
	declaration := binding.Declaration("order-publisher", "1.0.0")
	preflight, err := scenarios.PreflightRun(ctx, &remotev1.PreflightRunRequest{Definition: entry.GetDefinition(), Target: target, RequiredFeatures: features,
		Binding: &remotev1.PreflightRunRequest_RemoteBinding{RemoteBinding: declaration}})
	if err != nil || preflight.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the registered operations perform the plan: %v %v", preflight, err)
	}
	op, err := scenarios.CreateBoundRun(ctx, &remotev1.CreateBoundRunRequest{IdempotencyKey: "quickstart-bind-1", Definition: entry.GetDefinition(), Target: target,
		Binding: declaration, RequiredFeatures: features, EvidencePolicy: remotev1.RunEvidencePolicy_RUN_EVIDENCE_POLICY_RETAIN_TERMINAL})
	if err != nil || op.GetCreateRun().GetRunId() == "" {
		t.Fatalf("creating the bound run: %v %v", op, err)
	}
	runID := op.GetCreateRun().GetRunId()
	created, err := scenarios.GetRun(ctx, &remotev1.GetRunRequest{RunId: runID})
	if err != nil {
		t.Fatal(err)
	}

	run := bindingsession.Run{ID: runID, HostInstanceID: capabilities.GetHostInstanceId(), Digest: created.GetExecution().GetBinding().GetDigest()}
	ended := make(chan error, 1)
	go func() { ended <- binding.Serve(ctx, scenarios, run, bindingsession.NewJournal()) }()

	events, err := scenarios.StreamRunEvents(ctx, &remotev1.StreamRunEventsRequest{RunId: runID, RequiredFeatures: []string{"scenario.events.v1"}})
	if err != nil {
		t.Fatalf("streaming the run's events: %v", err)
	}
	for {
		event, err := events.Recv()
		if err != nil {
			t.Fatalf("the run's events ended before its outcome: %v", err)
		}
		if event.GetTerminal() != nil {
			break
		}
	}
	result, err := scenarios.GetRun(ctx, &remotev1.GetRunRequest{RunId: runID})
	if err != nil {
		t.Fatal(err)
	}
	outcome := result.GetOutcome()
	if outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED || len(outcome.GetAssertions()) == 0 {
		t.Fatalf("a correct implementation passes on the broker's own evidence: %v (%s)", outcome.GetKind(), outcome.GetDetail())
	}
	for _, assertion := range outcome.GetAssertions() {
		if !assertion.GetPassed() {
			t.Errorf("an assertion did not hold: %v", assertion)
		}
	}
	if err := <-ended; err != nil {
		t.Fatalf("the session was served to its end and its clients released: %v", err)
	}
}
