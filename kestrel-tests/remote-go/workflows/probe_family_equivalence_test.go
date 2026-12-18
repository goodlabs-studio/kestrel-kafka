// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/prototext"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The operation-family qualification of the ApiVersions probe and the exact throttle probe (#525, S21): hand-authored experiments held in tests (the Java builders write
// them to contracts/equivalence/definitions, and the Java test requires the files to be what the builders produce), submitted here to the remote host with the Go
// consumer application, which performs the probes over raw protocol frames. Each run is held to the fixture the Java local binding produced for the same experiment: the
// same definition digest, verdict, assertions judged and receipts. Nothing is claimed for a catalogue recipe that also uses the family.

const handAuthored = "hand-authored experiment held in tests"

var (
	probeAPIVersions = reference{"probe.api-versions", "authored"}
	probeThrottle    = reference{"probe.throttle-produce", "authored"}
	probePair        = reference{"probe.protocol-probe-pair", "authored"}

	probeThrottleFetch    = reference{"probe.throttle-fetch", "authored"}
	probeThrottleMetadata = reference{"probe.throttle-metadata", "authored"}
)

func loadDefinition(t *testing.T, name string) *remotev1.ScenarioDefinition {
	t.Helper()
	text, err := os.ReadFile(filepath.Join("..", "contracts", "equivalence", "definitions", name+".textproto"))
	if err != nil {
		t.Fatalf("the definition the Java builders wrote is missing (%v); record it with KESTREL_UPDATE_EQUIVALENCE=1 from the Java test", err)
	}
	d := &remotev1.ScenarioDefinition{}
	if err := prototext.Unmarshal(text, d); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return d
}

// observedOnlyAnswers turns every answer the definition states into the statement that it is observed only, as the Java side derives it.
func observedOnlyAnswers(t *testing.T, d *remotev1.ScenarioDefinition) {
	t.Helper()
	d.Revision, d.Parameters, d.Arguments = "", nil, nil
	changed := 0
	for _, assertion := range d.GetAssertions() {
		if statement := assertion.GetActionAnswer(); statement != nil {
			for _, answer := range statement.GetAnswers() {
				answer.Answer = &remotev1.ActionAnswer_ObservedOnly{ObservedOnly: &remotev1.ObservedOnlyAnswer{}}
				changed++
			}
		}
	}
	if changed == 0 {
		t.Fatalf("the definition states no answer")
	}
}

func TestEquivalence_theProbeFamiliesAreJudgedLikeTheJavaLocalBindingJudgesThem(t *testing.T) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	cases := []struct {
		file         string
		experiment   reference
		definition   string
		defect       rb.ConsumerDefect
		unreported   bool
		observedOnly bool
	}{
		{"probe-api-versions", probeAPIVersions, "probe-api-versions", rb.ConsumerHonest, false, false},
		{"probe-api-versions-unreported", probeAPIVersions, "probe-api-versions", rb.ConsumerHonest, true, false},
		{"probe-api-versions-wrong-range", probeAPIVersions, "probe-api-versions", rb.ReportsAWrongProbeAnswer, false, false},
		{"probe-api-versions-sends-nothing", probeAPIVersions, "probe-api-versions", rb.ProbesNothing, false, false},
		{"probe-throttle-produce", probeThrottle, "probe-throttle-produce", rb.ConsumerHonest, false, false},
		{"probe-throttle-produce-unreported", probeThrottle, "probe-throttle-produce", rb.ConsumerHonest, true, false},
		{"probe-throttle-produce-wrong-throttle", probeThrottle, "probe-throttle-produce", rb.ReportsAWrongProbeAnswer, false, false},
		{"probe-throttle-produce-sends-nothing", probeThrottle, "probe-throttle-produce", rb.ProbesNothing, false, false},
		{"probe-throttle-produce-observed-only", probeThrottle, "probe-throttle-produce", rb.ConsumerHonest, false, true},
		{"probe-throttle-produce-observed-only-unreported", probeThrottle, "probe-throttle-produce", rb.ConsumerHonest, true, true},
		{"probe-throttle-fetch", probeThrottleFetch, "probe-throttle-fetch", rb.ConsumerHonest, false, false},
		{"probe-throttle-fetch-unreported", probeThrottleFetch, "probe-throttle-fetch", rb.ConsumerHonest, true, false},
		{"probe-throttle-fetch-wrong-throttle", probeThrottleFetch, "probe-throttle-fetch", rb.ReportsAWrongProbeAnswer, false, false},
		{"probe-throttle-fetch-sends-nothing", probeThrottleFetch, "probe-throttle-fetch", rb.ProbesNothing, false, false},
		{"probe-throttle-fetch-observed-only", probeThrottleFetch, "probe-throttle-fetch", rb.ConsumerHonest, false, true},
		{"probe-throttle-fetch-observed-only-unreported", probeThrottleFetch, "probe-throttle-fetch", rb.ConsumerHonest, true, true},
		{"probe-throttle-metadata", probeThrottleMetadata, "probe-throttle-metadata", rb.ConsumerHonest, false, false},
		{"probe-throttle-metadata-unreported", probeThrottleMetadata, "probe-throttle-metadata", rb.ConsumerHonest, true, false},
		{"probe-throttle-metadata-wrong-throttle", probeThrottleMetadata, "probe-throttle-metadata", rb.ReportsAWrongProbeAnswer, false, false},
		{"probe-throttle-metadata-sends-nothing", probeThrottleMetadata, "probe-throttle-metadata", rb.ProbesNothing, false, false},
		{"probe-throttle-metadata-observed-only", probeThrottleMetadata, "probe-throttle-metadata", rb.ConsumerHonest, false, true},
		{"probe-throttle-metadata-observed-only-unreported", probeThrottleMetadata, "probe-throttle-metadata", rb.ConsumerHonest, true, true},
		{"probe-protocol-pair", probePair, "probe-protocol-pair", rb.ConsumerHonest, false, false},
		{"probe-protocol-pair-unreported", probePair, "probe-protocol-pair", rb.ConsumerHonest, true, false},
		{"probe-protocol-pair-wrong-outcome", probePair, "probe-protocol-pair", rb.ReportsAWrongProbeAnswer, false, false},
		{"probe-protocol-pair-sends-nothing", probePair, "probe-protocol-pair", rb.ProbesNothing, false, false},
	}
	for i, c := range cases {
		binding := rb.NewConsumerClient(c.defect).Binding()
		if c.unreported {
			binding = rb.Unreported(binding)
		}
		d := loadDefinition(t, c.definition)
		derivation := handAuthored
		if c.observedOnly {
			observedOnlyAnswers(t, d)
			derivation = handAuthored + ", every answer observed only"
		}
		run := s.createBound(t, fmt.Sprintf("probe-family-%d", i), d, binding.Declaration("consumer-client", "1.0.0"))
		ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
		result, events := s.finish(t, run.ID)
		if err := <-ended; err != nil {
			t.Fatalf("%s: %v", c.file, err)
		}
		got := shapeOf(c.experiment, result, events, true, derivation)
		path := filepath.Join("..", "contracts", "equivalence", c.file+".shape")
		if update {
			if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: the fixture both sides must produce is missing (%v)", c.file, err)
		}
		if string(want) != got {
			t.Fatalf("%s: the remote binding's outcome is not the one the Java local binding's is (outcome detail: %q).\nfixture:\n%s\nremote:\n%s", c.file, result.GetOutcome().GetDetail(), want, got)
		}
	}
}
