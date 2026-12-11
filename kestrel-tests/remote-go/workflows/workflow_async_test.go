// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

const (
	runSync = "scenario.run-sync.v1"
	signals = "scenario.signals.v1"
)

// arrival is the typed signal that claims quiescence at a checkpoint and asks to be answered once the engine has granted resume.
func (s *session) arrival(id, checkpoint string) *remotev1.SignalRunRequest {
	return &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: []string{signals},
		Signal: &remotev1.SignalRunRequest_CheckpointArrival{CheckpointArrival: &remotev1.CheckpointArrival{Name: checkpoint, AwaitResumeMillis: 60000}}}
}

// complete is the typed signal of a workload that is done and reports nothing.
func (s *session) complete(id string) *remotev1.SignalRunRequest {
	return &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: []string{signals},
		Signal: &remotev1.SignalRunRequest_BareCompletion{BareCompletion: &remotev1.BareCompletion{}}}
}

// session is a connection to a host with the bearer credential on every call.
type session struct {
	t         *testing.T
	ctx       context.Context
	scenarios remotev1.ScenariosClient
	conn      *grpc.ClientConn
	address   string
	instance  string
	secret    string
}

func connect(t *testing.T, hostArguments ...string) *session {
	t.Helper()
	address, secret, instance := startHost(t, hostArguments...)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+secret), 4*time.Minute)
	t.Cleanup(cancel)
	return &session{t: t, ctx: ctx, scenarios: remotev1.NewScenariosClient(conn), conn: conn, address: address, instance: instance, secret: secret}
}

func target() *remotev1.ExecutionTarget {
	options := map[string]string{}
	if executable := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); executable != "" {
		options["executable"] = executable
	}
	return &remotev1.ExecutionTarget{Backend: "kfake", BackendOptions: options}
}

func step(kind func(*remotev1.ScenarioStep)) *remotev1.ScenarioStep {
	s := &remotev1.ScenarioStep{}
	kind(s)
	return s
}

// definition is an experiment with an external workload that pauses at one checkpoint ("pause"): the engine resumes it once the
// "gate" barrier is signalled, and the run passes when the workload's client produced.
func definition(name string) *remotev1.ScenarioDefinition {
	atLeast, api := uint32(1), int32(0)
	return &remotev1.ScenarioDefinition{
		SchemaVersion:  1,
		Name:           name,
		Cluster:        &remotev1.ClusterSpec{Brokers: 1, Topics: []*remotev1.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		DeadlineMillis: 120000,
		Workload:       untypedWorkload(),
		Assertions: []*remotev1.ScenarioAssertion{{Kind: &remotev1.ScenarioAssertion_RequestObserved{
			RequestObserved: &remotev1.RequestObservedAssertion{ApiKey: &api, AtLeast: &atLeast}}}},
		Steps: []*remotev1.ScenarioStep{
			step(func(s *remotev1.ScenarioStep) {
				s.Kind = &remotev1.ScenarioStep_StartWorkload{StartWorkload: &remotev1.StartWorkloadStep{}}
			}),
			step(func(s *remotev1.ScenarioStep) {
				s.Kind = &remotev1.ScenarioStep_AwaitWorkloadCheckpoint{AwaitWorkloadCheckpoint: &remotev1.AwaitWorkloadCheckpointStep{Name: "pause"}}
			}),
			step(func(s *remotev1.ScenarioStep) {
				s.Kind = &remotev1.ScenarioStep_AwaitSignal{AwaitSignal: &remotev1.AwaitSignalStep{Name: "gate"}}
			}),
			step(func(s *remotev1.ScenarioStep) {
				s.Kind = &remotev1.ScenarioStep_ResumeWorkload{ResumeWorkload: &remotev1.ResumeWorkloadStep{Name: "pause"}}
			}),
			step(func(s *remotev1.ScenarioStep) {
				s.Kind = &remotev1.ScenarioStep_AwaitWorkload{AwaitWorkload: &remotev1.AwaitWorkloadStep{}}
			}),
		},
	}
}

func (s *session) create(key string, d *remotev1.ScenarioDefinition) (runID string, events remotev1.Scenarios_StreamRunEventsClient) {
	s.t.Helper()
	created, err := s.scenarios.CreateRun(s.ctx, &remotev1.CreateRunRequest{RequiredFeatures: withContract(nil), IdempotencyKey: key, Definition: d, Target: target()})
	if err != nil || created.GetCreateRun().GetRunId() == "" {
		s.t.Fatalf("creating the run: %v %v", created, err)
	}
	runID = created.GetCreateRun().GetRunId()
	// One stream carries every wait of the workflow; listing the feature makes a host that cannot announce endpoints refuse it.
	events, err = s.scenarios.StreamRunEvents(s.ctx, &remotev1.StreamRunEventsRequest{RunId: runID, RequiredFeatures: []string{runSync}})
	if err != nil {
		s.t.Fatalf("streaming the run's events: %v", err)
	}
	return runID, events
}

// await reads the stream until an event satisfies wanted; the run ending first is returned as that terminal event instead.
func await(t *testing.T, events remotev1.Scenarios_StreamRunEventsClient, wanted func(*remotev1.RunEvent) bool) *remotev1.RunEvent {
	t.Helper()
	for {
		event, err := events.Recv()
		if err != nil {
			t.Fatalf("the run's events ended before the awaited one: %v", err)
		}
		if wanted(event) || event.GetTerminal() != nil {
			return event
		}
	}
}

func produce(t *testing.T, bootstrap string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrap), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := client.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr(); err != nil {
		t.Fatalf("producing through the cluster the run opened: %v", err)
	}
}

func isEndpoints(e *remotev1.RunEvent) bool { return e.GetEndpointsPublished() != nil }
func isTerminal(e *remotev1.RunEvent) bool  { return e.GetTerminal() != nil }

// Workflow W6: the consumer of an external run waits for the endpoints by the event that announces them, arrives at a checkpoint and
// is answered when the engine grants resume, and learns that a run ended first from the stream, never from a loop of GetRun.
func TestWorkflowAsync_EndpointsEventThenArriveAndResume(t *testing.T) {
	s := connect(t)
	id, events := s.create("async-1", definition("async"))

	published := await(t, events, isEndpoints)
	if !isEndpoints(published) {
		t.Fatalf("the run ended before it announced its endpoints: %v", published)
	}
	produce(t, published.GetEndpointsPublished().GetBootstrapServers()[0])

	// Arrive and be answered once the engine has granted resume: the gate is the engine's to close, so open it first.
	gate := &remotev1.SignalRunRequest{RunId: id, RequiredFeatures: []string{signals},
		Signal: &remotev1.SignalRunRequest_Barrier{Barrier: &remotev1.BarrierSignal{Name: "gate"}}}
	if _, err := s.scenarios.SignalRun(s.ctx, gate); err != nil {
		t.Fatal(err)
	}
	arrival, err := s.scenarios.SignalRun(s.ctx, s.arrival(id, "pause"))
	if err != nil || !slices.Contains(arrival.GetRun().GetResumedWorkloadCheckpoints(), "pause") {
		t.Fatalf("the arrival is answered when resume is granted: %v %v", arrival, err)
	}
	if _, err := s.scenarios.SignalRun(s.ctx, s.complete(id)); err != nil {
		t.Fatal(err)
	}
	outcome := await(t, events, isTerminal).GetTerminal().GetOutcome()
	if outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED {
		t.Fatalf("the run is not a pass: %v", outcome)
	}

	// A run that ends before it can publish (an unsupported mutation is refused at preflight) is learned of from the same stream,
	// at once, with its result: the wait does not run out a bound.
	refused := definition("async-refused")
	refused.Steps = append([]*remotev1.ScenarioStep{step(func(st *remotev1.ScenarioStep) {
		partitions := uint32(2)
		st.Kind = &remotev1.ScenarioStep_Mutate{Mutate: &remotev1.MutateStep{Mutation: &remotev1.MutateStep_ExpandPartitions{
			ExpandPartitions: &remotev1.ExpandPartitionsMutation{Topic: "t", Partitions: &partitions}}}}
	})}, refused.Steps...)
	_, second := s.create("async-2", refused)
	first := await(t, second, isEndpoints)
	if isEndpoints(first) || first.GetTerminal().GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED {
		t.Fatalf("the refused run ends first, UNSUPPORTED, with no endpoints: %v", first)
	}
}

// canDial reports whether something answers at the address: how a consumer sees that a run left nothing behind.
func canDial(address string) bool {
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// The workload a definition declares is the WorkloadContract union (feature scenario.workload-contract.v1); a consumer-driven workload
// without a typed plan is "untyped".
func untypedWorkload() *remotev1.WorkloadContract {
	return &remotev1.WorkloadContract{Kind: &remotev1.WorkloadContract_Untyped{Untyped: &emptypb.Empty{}}}
}

// withContract adds the feature every definition needs (scenario.workload-contract.v1) to the features a request lists.
func withContract(features []string) []string {
	return append(slices.Clone(features), "scenario.workload-contract.v1")
}
