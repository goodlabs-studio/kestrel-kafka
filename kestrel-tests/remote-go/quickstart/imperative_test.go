// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package quickstart

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// Uses only the generated RPCs and the host launcher and ordinary producer from quickstart_test.go.
// --8<-- [start:remote-imperative]
func TestQuickstartImperative_LostAcknowledgment(t *testing.T) {
	address, principalSecret := startHost(t)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	principal := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+principalSecret)
	host, err := remotev1.NewHostClient(conn).GetCapabilities(principal, &remotev1.GetCapabilitiesRequest{})
	if err != nil || host.GetHostInstanceId() == "" {
		t.Fatalf("discover host: %v %v", host, err)
	}
	instance := host.GetHostInstanceId()

	// The session has its own credential; the host stores only its verifier.
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	secret := hex.EncodeToString(raw)
	digest := sha256.Sum256([]byte(secret))
	session := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+secret)
	options := map[string]string{}
	if exe := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); exe != "" {
		options["executable"] = exe
	}
	sessions := remotev1.NewSessionsClient(conn)
	opened, err := sessions.CreateSession(principal, &remotev1.CreateSessionRequest{
		IdempotencyKey: "open", HostInstanceId: instance, Backend: "kfake", BackendOptions: options,
		Specification: &remotev1.ClusterSpec{Brokers: 1,
			Topics: []*remotev1.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		SessionCredentialVerifier: &remotev1.CredentialVerifier{Algorithm: "sha-256", Digest: digest[:]},
		DeclaredCapabilityIds:     []string{"fault.arming", "fault.after-apply-before-response.disconnect.api-0", "observation.events", "state.inspection", "state.read.partition-offsets", "state.guarantee.at-least-frontier"},
	})
	if err != nil || opened.GetState() != remotev1.OperationState_SUCCEEDED || opened.GetCreateSession().GetOpened() == nil {
		t.Fatalf("open session: %v %v", opened, err)
	}
	cluster := opened.GetCreateSession().GetOpened()
	id := cluster.GetSessionId()
	// On failure, the exclusive host's cleanup releases any remaining session.
	if len(cluster.GetBootstrapServers()) == 0 {
		t.Fatal("no Kafka endpoint")
	}

	faults := remotev1.NewFaultsClient(conn)
	api, topic, partition := int32(0), "t", uint32(0)
	phase := remotev1.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE
	armed, err := faults.ArmFault(session, &remotev1.ArmFaultRequest{
		SessionId: id, HostInstanceId: instance, IdempotencyKey: "arm",
		Rule: &remotev1.FaultRuleSpec{RuleId: "lost", Phase: phase,
			Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1, Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
			Action:   &remotev1.FaultAction{Kind: &remotev1.FaultAction_DisconnectConnection{DisconnectConnection: &remotev1.DisconnectConnectionAction{}}}},
	})
	if err != nil || armed.GetState() != remotev1.OperationState_SUCCEEDED || armed.GetArmFault() == nil {
		t.Fatalf("arm fault: %v %v", armed, err)
	}
	// The native franz-go client retains its producer identity across the retry.
	if err := produceWithRetries(cluster.GetBootstrapServers()[0]); err != nil {
		t.Fatalf("produce with retry: %v", err)
	}
	fired, err := faults.WaitFault(session, &remotev1.WaitFaultRequest{SessionId: id, HostInstanceId: instance, RuleId: "lost", Kind: remotev1.FaultWaitKind_FAULT_WAIT_KIND_FIRED, TimeoutMillis: 10000})
	if err != nil || fired.GetFired().GetFaultApplied().GetRuleId() != "lost" || fired.GetFired().GetFaultApplied().GetPhase() != phase {
		t.Fatalf("fault was not established at the selected phase: %v %v", fired, err)
	}
	witness, err := remotev1.NewStateClient(conn).ReadState(session, &remotev1.ReadStateRequest{
		SessionId: id, HostInstanceId: instance, Minimum: remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER,
		Query: &remotev1.StateQuery{Kind: &remotev1.StateQuery_PartitionOffsets{PartitionOffsets: &remotev1.PartitionOffsetsQuery{Partitions: []*remotev1.TopicPartitionRef{{Topic: topic, Partition: partition}}}}},
	})
	entries := witness.GetPresent().GetPartitionOffsets().GetOffsets()
	if err != nil || witness.GetGuarantee() != remotev1.StateGuarantee_STATE_GUARANTEE_AT_LEAST_FRONTIER || witness.Frontier == nil || len(entries) != 1 || entries[0].GetPartition().GetTopic() != topic || entries[0].GetPartition().GetPartition() != partition || entries[0].GetLogStart() != 0 || entries[0].GetHighWatermark() != 1 {
		t.Fatalf("expected one append on the selected empty partition: %v %v", witness, err)
	}
	cleaned, err := faults.DisarmAllFaults(session, &remotev1.DisarmAllFaultsRequest{SessionId: id, HostInstanceId: instance, IdempotencyKey: "disarm"})
	if err != nil || cleaned.GetState() != remotev1.OperationState_SUCCEEDED || cleaned.GetDisarmAllFaults() == nil || len(cleaned.GetDisarmAllFaults().GetResidual()) != 0 {
		t.Fatalf("disarm: %v %v", cleaned, err)
	}
	finished, err := sessions.FinishSession(session, &remotev1.FinishSessionRequest{SessionId: id, HostInstanceId: instance, IdempotencyKey: "finish"})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED || finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("complete trace required: %v %v", finished, err)
	}
	applications := 0
	for _, event := range finished.GetFinishSession().GetComplete().GetEvents() {
		if a := event.GetFaultApplied(); a != nil && a.GetRuleId() == "lost" {
			applications++
		}
	}
	if applications != 1 {
		t.Fatalf("expected one applied fault, got %d", applications)
	}
}

// --8<-- [end:remote-imperative]

// --8<-- [start:catalogue-bind]
func TestQuickstartCatalogue_BindDefinition(t *testing.T) {
	address, secret := startHost(t)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	principal := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+secret)
	catalogue := remotev1.NewCatalogueClient(conn)
	entry, err := catalogue.InstantiateScenario(principal, &remotev1.InstantiateScenarioRequest{
		Id: "produce.after-apply-response-loss-retry", Revision: "10",
		Arguments:        map[string]string{"topic": "orders", "prefix": "example-"},
		RequiredFeatures: []string{"scenario.catalogue.instantiate.v1", "scenario.workload-contract.v1", "scenario.action-ids.v1", "scenario.actor-workload.v1", "scenario.actor-read.v1", "scenario.client-operation-receipts.v1", "scenario.protocol-actors.v1"},
	})
	if err != nil || entry.GetRevision() != "10" || entry.GetDefinition() == nil || entry.GetDefinitionDigest() == "" || len(entry.GetRequiredCapabilityIds()) == 0 {
		t.Fatalf("bind catalogue definition: %v %v", entry, err)
	}
	plan := entry.GetDefinition().GetWorkload().GetActorPlan()
	if plan.GetTopic() != "orders" || len(plan.GetActions()) == 0 {
		t.Fatalf("bound workload: %v", plan)
	}
	// Inspect the plan's actions before deciding how to drive the real application.
	for _, action := range plan.GetActions() {
		t.Logf("action=%s", action.GetId())
	}
	// Binding alone has not run the scenario or provisioned a Kafka cluster.
}

// --8<-- [end:catalogue-bind]
