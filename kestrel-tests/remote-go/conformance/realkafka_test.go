// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

//go:build realkafka

package conformance

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/prototext"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// RK-08 in Go (ADR-0017, ADR-0021, #299): a harness written in Go reaches the real Kafka backend through the versioned remote API
// alone. It names the backend and its options in the execution target, the host hands back the endpoint the workload must use, the
// workload (an unmodified franz-go producer, owned by the harness) runs against real Apache Kafka, and the host judges the same
// kinds of assertions it judges for kfake: a response withheld before it is sent is applied once and the producer's retry is
// observed. It is not a row of contracts.tsv: those describe the host against a backend-independent double and kfake, and the
// real backend is what the Java suite's RealKafkaRemoteScenarioTest runs through a real host as well. This one is opt-in
// (go test -tags realkafka, ./gradlew :kestrel-tests:remote-go:goTestRealKafka), needs Docker and a host that carries the
// managed provisioner, and fails, never skips, without them.
const withheldAcknowledgmentScenario = `
schema_version: 1
name: "real-kafka-withheld-acknowledgment-then-retry"
cluster {
  brokers: 1
  topics { name: "t" partitions: 1 }
  kafka_release { major: 3 minor: 9 }
}
steps {
  arm {
    rule {
      rule_id: "r1"
      selector { api_key: 0 topic: "t" partition: 0 occurrence: 1 scope: OCCURRENCE_SCOPE_TOPIC_PARTITION }
      phase: REQUEST_PHASE_BEFORE_SEND
      action { withhold_response { } }
    }
  }
}
assertions { request_observed { api_key: 0 at_least: 2 } }
assertions { fault_applied { rule_id: "r1" exactly: 1 } }
deadline_millis: 240000
steps { start_workload {} }
steps { await_workload {} }
external_workload: true
`

func realKafkaTarget() *remotev1.ExecutionTarget {
	return &remotev1.ExecutionTarget{Backend: "kafka", BackendOptions: map[string]string{"provisioner": "managed"}}
}

func TestRealKafka_aGoHarnessSelectsTheRealKafkaBackendByNameRunsItsOwnWorkloadAndEveryAssertionPasses(t *testing.T) {
	f := fixtureOn(startHost(t), secret()) // a host of its own and no parallelism: real Kafka runs in a container, which this opt-in suite starts one at a time
	d := &remotev1.ScenarioDefinition{}
	if err := prototext.Unmarshal([]byte(withheldAcknowledgmentScenario), d); err != nil {
		t.Fatalf("the scenario does not parse: %v", err)
	}

	op, err := f.createRunOn("real-kafka-1", d, realKafkaTarget())
	if err != nil {
		t.Fatalf("a host that carries the real Kafka backend accepts the run: %v", err)
	}
	id := runIDOf(t, op)
	published := f.awaitPublished(t, id)

	// An unmodified idempotent franz-go producer: the withheld acknowledgment ends with its own request timeout, and it retries.
	cl, err := kgo.NewClient(kgo.SeedBrokers(published.GetBootstrapServers()[0]), kgo.DefaultProduceTopic("t"),
		kgo.RecordRetries(5), kgo.ProduceRequestTimeout(2*time.Second), kgo.RecordDeliveryTimeout(40*time.Second),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	result := cl.ProduceSync(ctx, &kgo.Record{Value: []byte("hello")})
	cl.Close()
	if err := result.FirstErr(); err != nil {
		t.Fatalf("the producer retries the applied, unacknowledged write and is answered: %v", err)
	}
	if offset := result[0].Record.Offset; offset != 0 {
		t.Fatalf("the retry is answered with the offset of the one write that was applied: %d", offset)
	}

	f.signalWorkload(t, id)
	run := f.awaitTerminal(t, id)
	if !isRunPass(run) {
		t.Fatalf("the run passes on the real Kafka backend: %v", run)
	}
	if got := len(run.GetOutcome().GetAssertions()); got != 2 {
		t.Fatalf("the two assertions were judged: %d (%v)", got, run.GetOutcome())
	}
}

func TestRealKafka_aPhaseTheInterposerCannotOfferIsRefusedUnsupportedAtPreflightNamingTheCapability(t *testing.T) {
	f := fixtureOn(startHost(t), secret()) // a host of its own and no parallelism: real Kafka runs in a container, which this opt-in suite starts one at a time
	d := &remotev1.ScenarioDefinition{}
	text := withheldAcknowledgmentScenario
	for _, pair := range [][2]string{
		{"REQUEST_PHASE_BEFORE_SEND", "REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE"},
		{"action { withhold_response { } }", "action { disconnect_connection { } }"},
	} {
		text = replaceOnce(t, text, pair[0], pair[1])
	}
	if err := prototext.Unmarshal([]byte(text), d); err != nil {
		t.Fatalf("the scenario does not parse: %v", err)
	}

	op, err := f.createRunOn("real-kafka-after-apply", d, realKafkaTarget())
	if err != nil {
		t.Fatal(err)
	}
	run := f.awaitTerminal(t, runIDOf(t, op))

	if run.GetOutcome().GetKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED {
		t.Fatalf("the interposer has no after-apply phase, so the run is unsupported: %v", run)
	}
	found := false
	for _, id := range run.GetOutcome().GetMissingCapabilityIds() {
		found = found || id == "fault.after-apply-before-response.disconnect.api-0"
	}
	if !found {
		t.Fatalf("the refusal names the capability that is missing: %v", run.GetOutcome())
	}
}

func replaceOnce(t *testing.T, text, from, to string) string {
	t.Helper()
	i := indexOf(text, from)
	if i < 0 {
		t.Fatalf("%q is not in the scenario", from)
	}
	return text[:i] + to + text[i+len(from):]
}

func indexOf(text, part string) int {
	for i := 0; i+len(part) <= len(text); i++ {
		if text[i:i+len(part)] == part {
			return i
		}
	}
	return -1
}
