// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/prototext"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The cross-client run (D6-06, S10a follow-up): ONE scenario definition (contracts/cross-client.textproto), run by franz-go here
// and by an unmodified Apache Kafka producer in the Java suite (kestrel-tests/kfake-backend, CrossClientScenarioTest), each
// against the real host and the real sidecar, each required to get the same outcome from the same three assertions. This is not
// a catalogue row (a row is implemented in both suites under one id by the same kind of test; here the clients differ and the
// definition is the shared part), so the honesty check does not count it; the file is the single place the assertions live.

// --8<-- [start:remote-load-scenario]
func sharedScenario(t *testing.T) *remotev1.ScenarioDefinition {
	t.Helper()
	text, err := os.ReadFile(filepath.Join("..", "contracts", "cross-client.textproto"))
	if err != nil {
		t.Fatal(err)
	}
	d := &remotev1.ScenarioDefinition{}
	if err := prototext.Unmarshal(text, d); err != nil {
		t.Fatalf("the shared scenario does not parse: %v", err)
	}
	return d
}

// --8<-- [end:remote-load-scenario]

// --8<-- [start:remote-run-test]
func TestCrossClient_franzGoRunsTheSharedScenarioAndEveryAssertionOfItPasses(t *testing.T) {
	f := newFixture(t)
	d := sharedScenario(t)
	if len(d.GetAssertions()) != 3 || len(d.GetSteps()) != 3 {
		t.Fatalf("the shared scenario states one step and three assertions: %v", d)
	}

	id := f.createRun(t, "k1", d)
	if err := produceRetrying(t, f.awaitPublished(t, id).GetBootstrapServers()[0]); err != nil {
		t.Fatalf("an unmodified franz-go client retries the retriable error and is answered: %v", err)
	}
	f.signalWorkload(t, id)
	run := f.awaitTerminal(t, id)

	if !isRunPass(run) {
		t.Fatalf("the shared scenario passes for franz-go: %v", run)
	}
	if got := len(run.GetOutcome().GetAssertions()); got != 3 {
		t.Fatalf("the same three assertions were judged: %d (%v)", got, run.GetOutcome())
	}
	if run.GetProvenance().GetDigest() == "" {
		t.Logf("the run states no definition digest: %v", run.GetProvenance())
	} else {
		t.Logf("shared scenario digest %s", run.GetProvenance().GetDigest())
	}
}

// --8<-- [end:remote-run-test]
