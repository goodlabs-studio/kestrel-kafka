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

// The operation-family qualification of the Fetch addressed by an identity the application finds itself (#616): the hand-authored experiment held in the Java tests
// (TopicIdFetchExperiments, written to contracts/equivalence/definitions) is submitted to the remote host with the Go consumer application, which asks its own Metadata (v12) for the
// topic's identity and Fetches the partition by it (v16). Each run is held to the fixture the Java local binding produced: the same definition digest, verdict, assertions judged and
// receipts (the identity is the cluster's, the error is the broker's).

var topicIDFetchV16 = reference{"fetch.topic-id-application-resolved", "authored"}

func TestEquivalence_theFetchTheApplicationResolvesIsJudgedLikeTheJavaLocalBindingJudgesIt(t *testing.T) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	cases := []struct {
		file       string
		experiment reference
		definition string
		defect     rb.ConsumerDefect
		unreported bool
	}{
		{"topic-id-fetch-v16", topicIDFetchV16, "topic-id-fetch-v16", rb.ConsumerHonest, false},
		{"topic-id-fetch-v16-unreported", topicIDFetchV16, "topic-id-fetch-v16", rb.ConsumerHonest, true},
		{"topic-id-fetch-v16-foreign-identity", topicIDFetchV16, "topic-id-fetch-v16", rb.ReportsAForeignTopicID, false},
		{"topic-id-fetch-v16-accepts-every-read", topicIDFetchV16, "topic-id-fetch-v16", rb.AcceptsEveryRead, false},
		{"topic-id-fetch-v16-sends-nothing", topicIDFetchV16, "topic-id-fetch-v16", rb.FetchesNothing, false},
	}
	for i, c := range cases {
		binding := rb.NewConsumerClient(c.defect).Binding()
		if c.unreported {
			binding = rb.Unreported(binding)
		}
		d := loadDefinition(t, c.definition)
		run := s.createBound(t, fmt.Sprintf("topic-id-fetch-v16-%d", i), d, binding.Declaration("consumer-client", "1.0.0"))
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
