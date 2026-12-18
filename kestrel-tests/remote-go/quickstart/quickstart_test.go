// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Package quickstart is the complete, self-contained remote-control example of the documentation: one file that starts a
// KESTREL host, runs one scenario against it from Go and judges the verdict. It uses only the generated kestrel.remote.v1
// bindings, grpc and franz-go, none of the conformance suite's fixtures, so it can be copied into a Go module of your own
// (import the bindings you generated from remote.proto in place of remotev1). The documentation shows this file as it is.
//
// It needs KESTREL_JAVA (a Java 17 launcher) and KESTREL_HOST_CLASSPATH (the host's classpath, from a pin or from the build),
// and fails without them: a run without a real host proves nothing. KESTREL_SIDECAR_EXECUTABLE is optional.
package quickstart

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/prototext"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// --8<-- [start:quickstart-start-host]

// startHost launches the host as a child process, hands it the verifier of a secret only this test knows, waits for its
// ready line and returns the loopback address and the secret. When the test ends it closes the host's input, which is
// how the host is told to stop, and requires it to exit cleanly.
func startHost(t *testing.T) (address, secret string) {
	t.Helper()
	java, classpath := os.Getenv("KESTREL_JAVA"), os.Getenv("KESTREL_HOST_CLASSPATH")
	if java == "" || classpath == "" {
		t.Fatal("KESTREL_JAVA and KESTREL_HOST_CLASSPATH must name a Java launcher and the host's classpath")
	}
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	secret = hex.EncodeToString(raw)

	cmd := exec.Command(java, "-cp", classpath, "studio.goodlabs.kafka.kestrel.host.HostMain")
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the host: %v", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case err := <-exited:
			if err != nil {
				t.Errorf("the host must exit with status 0 once its input is closed: %v", err)
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			t.Error("the host did not exit within 30s of its input being closed")
		}
	})

	// The first line the host reads is the verifier of the credential; it never sees the secret itself.
	sum := sha256.Sum256([]byte(secret))
	if _, err := fmt.Fprintf(stdin, "sha-256:%s\n", hex.EncodeToString(sum[:])); err != nil {
		t.Fatalf("giving the host its credential verifier: %v", err)
	}

	ready := make(chan string, 1)
	go func() {
		reader := bufio.NewReader(stdout)
		for {
			line, err := reader.ReadString('\n')
			if strings.HasPrefix(line, "kestrel-host-ready ") {
				ready <- line
				_, _ = io.Copy(io.Discard, reader)
				return
			}
			if err != nil {
				close(ready)
				return
			}
		}
	}()
	select {
	case line, ok := <-ready:
		if !ok {
			t.Fatal("the host exited before it was ready")
		}
		for _, field := range strings.Fields(line) {
			if strings.HasPrefix(field, "address=") {
				address = strings.TrimPrefix(field, "address=")
			}
		}
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("the host was not ready within 60s")
	}
	return address, secret
}

// --8<-- [end:quickstart-start-host]

// --8<-- [start:quickstart-workload]

// produceWithRetries is the application under test: an unmodified franz-go producer that retries a retriable error itself.
func produceWithRetries(bootstrapServers string) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrapServers),
		kgo.DefaultProduceTopic("t"),
		kgo.RecordRetries(5),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return client.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")}).FirstErr()
}

// --8<-- [end:quickstart-workload]

// --8<-- [start:quickstart-run]

func TestQuickstart_aProducerThatRetriesRecoversFromARetriableErrorAndTheRunPasses(t *testing.T) {
	address, secret := startHost(t)
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// Every call carries the secret as a bearer token.
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+secret)
	scenarios := remotev1.NewScenariosClient(conn)

	// The scenario is data: the fault, the assertions and an external workload (your own Kafka client, run by this test).
	text, err := os.ReadFile(filepath.Join("..", "contracts", "cross-client.textproto"))
	if err != nil {
		t.Fatal(err)
	}
	definition := &remotev1.ScenarioDefinition{}
	if err := prototext.Unmarshal(text, definition); err != nil {
		t.Fatalf("the scenario does not parse: %v", err)
	}
	backendOptions := map[string]string{}
	if executable := os.Getenv("KESTREL_SIDECAR_EXECUTABLE"); executable != "" {
		backendOptions["executable"] = executable
	}

	created, err := scenarios.CreateRun(ctx, &remotev1.CreateRunRequest{RequiredFeatures: withContract(nil),
		IdempotencyKey: "quickstart-1",
		Definition:     definition,
		Target:         &remotev1.ExecutionTarget{Backend: "kfake", BackendOptions: backendOptions},
	})
	if err != nil {
		t.Fatalf("creating the run: %v", err)
	}
	if created.GetState() != remotev1.OperationState_SUCCEEDED || created.GetCreateRun().GetRunId() == "" {
		t.Fatalf("the run was not created: %v", created)
	}
	runID := created.GetCreateRun().GetRunId()

	// The run's own events are the one thing to wait on: read them from the first until the run says what you wait for. Listing
	// scenario.run-sync.v1 makes a host that cannot announce it refuse the stream instead of leaving you to poll.
	streamCtx, stopStreaming := context.WithTimeout(ctx, 120*time.Second)
	defer stopStreaming()
	events, err := scenarios.StreamRunEvents(streamCtx, &remotev1.StreamRunEventsRequest{
		RunId: runID, RequiredFeatures: []string{"scenario.run-sync.v1"},
	})
	if err != nil {
		t.Fatalf("streaming the run's events: %v", err)
	}
	awaitEvent := func(wanted func(*remotev1.RunEvent) bool) *remotev1.RunEvent {
		for {
			event, err := events.Recv()
			if err != nil {
				t.Fatalf("the run's events ended before the awaited one: %v", err)
			}
			if wanted(event) {
				return event
			}
			if event.GetTerminal() != nil {
				t.Fatalf("the run ended before the awaited event: %v", event.GetTerminal().GetOutcome())
			}
		}
	}

	// When the cluster is open the run announces its bootstrap servers: point the application under test at them.
	published := awaitEvent(func(e *remotev1.RunEvent) bool { return e.GetEndpointsPublished() != nil })
	if err := produceWithRetries(published.GetEndpointsPublished().GetBootstrapServers()[0]); err != nil {
		t.Fatalf("an unmodified client retries the retriable error and is answered: %v", err)
	}
	// Tell the host the workload is done, so it can judge the scenario's assertions on what it recorded.
	if _, err := scenarios.SignalRun(ctx, &remotev1.SignalRunRequest{RunId: runID, RequiredFeatures: []string{"scenario.signals.v1"},
		Signal: &remotev1.SignalRunRequest_BareCompletion{BareCompletion: &remotev1.BareCompletion{}}}); err != nil {
		t.Fatalf("signalling the workload: %v", err)
	}
	// The terminal event is the last one and carries the immutable outcome.
	outcome := awaitEvent(func(e *remotev1.RunEvent) bool { return e.GetTerminal() != nil }).GetTerminal().GetOutcome()

	// --8<-- [end:quickstart-run]
	// --8<-- [start:quickstart-verdict]

	// Only PASSED is success, and only when exactly the assertions the scenario states were judged and every one held:
	// a pass that judged fewer, more or other assertions than the definition asked for is not the evidence it claims.
	if outcome.GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED {
		t.Fatalf("the run is not a pass: %v (%s)", outcome.GetKind(), outcome.GetDetail())
	}
	judged := map[string]int{}
	for _, assertion := range outcome.GetAssertions() {
		judged[assertion.GetName()]++
		if !assertion.GetPassed() {
			t.Errorf("an assertion did not hold: %v", assertion)
		}
	}
	// The names the host gives the three assertions of the definition: request_observed, fault_applied and recovery.
	expected := map[string]int{
		"request-observed:api-0>=2":                               1,
		"fault-applied:r1=1":                                      1,
		"after rule r1 was applied, API 0 recovered within PT30S": 1,
	}
	if len(judged) != len(expected) {
		t.Errorf("the scenario states %d assertions, the verdict judged %v", len(expected), judged)
	}
	for name, count := range expected {
		if judged[name] != count {
			t.Errorf("assertion %q was judged %d times, want %d (judged: %v)", name, judged[name], count, judged)
		}
	}
	// --8<-- [end:quickstart-verdict]
}

// withContract adds the feature every definition needs (scenario.workload-contract.v1) to the features a request lists.
func withContract(features []string) []string {
	return append(append([]string(nil), features...), "scenario.workload-contract.v1")
}
