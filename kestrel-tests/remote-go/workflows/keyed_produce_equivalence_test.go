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

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
)

// The operation-family qualification of the keyed Produce (#525, S24g): the hand-authored experiment held in the Java tests (KeyedExperiments, written to
// contracts/equivalence/definitions) is submitted to the remote host with the Go consumer application, whose franz-go producer leaves the partition to its default key partitioner.
// Each run is held to the fixture the Java local binding produced: the same definition digest, verdict, assertions judged and receipts, with the partition and offset of every record
// in the order it was sent (so the two clients hash a key to the same partition, or the fixture would differ).

var (
	keyedProduce           = reference{"keyed.produce", "authored"}
	keyedProduceNamedTopic = reference{"keyed.produce-named-topic", "authored"}
)

func TestEquivalence_theKeyedProduceIsJudgedLikeTheJavaLocalBindingJudgesIt(t *testing.T) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	cases := []struct {
		file       string
		experiment reference
		definition string
		defect     rb.ConsumerDefect
		unreported bool
	}{
		{"keyed-produce", keyedProduce, "keyed-produce", rb.ConsumerHonest, false},
		{"keyed-produce-unreported", keyedProduce, "keyed-produce", rb.ConsumerHonest, true},
		{"keyed-produce-wrong-partition", keyedProduce, "keyed-produce", rb.ReportsAWrongKeyedPartition, false},
		{"keyed-produce-sends-nothing", keyedProduce, "keyed-produce", rb.SendsNoKeyedRecords, false},
		{"keyed-produce-named-topic", keyedProduceNamedTopic, "keyed-produce-named-topic", rb.ConsumerHonest, false},
		{"keyed-produce-named-topic-unreported", keyedProduceNamedTopic, "keyed-produce-named-topic", rb.ConsumerHonest, true},
		{"keyed-produce-named-topic-wrong-topic", keyedProduceNamedTopic, "keyed-produce-named-topic", rb.ProducesToThePrimaryTopic, false},
	}
	for i, c := range cases {
		binding := rb.NewConsumerClient(c.defect).Binding()
		if c.unreported {
			binding = rb.Unreported(binding)
		}
		d := loadDefinition(t, c.definition)
		run := s.createBound(t, fmt.Sprintf("keyed-produce-%d", i), d, binding.Declaration("consumer-client", "1.0.0"))
		ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
		result, events := s.finish(t, run.ID)
		if err := <-ended; err != nil {
			t.Fatalf("%s: %v", c.file, err)
		}
		got := shapeOf(c.experiment, result, events, true, handAuthored)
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
