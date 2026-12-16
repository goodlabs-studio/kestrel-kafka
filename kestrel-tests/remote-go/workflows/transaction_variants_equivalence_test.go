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

// The operation-family qualification of ProduceAttempt, CommitAttempt and AbandonTransaction (#615): the hand-authored experiments held in the Java tests
// (TransactionVariantExperiments, written to contracts/equivalence/definitions) are submitted to the remote host with the Go consumer application, which performs the
// operations against Kafka. Each run is held to the fixture the Java local binding produced: the same definition digest, verdict, assertions judged and receipts.
// ObserveProducerIdentity remains managed-only and is refused by name on the applications (reference-binding/transaction_variants_test.go).

var (
	txProduceAttempt     = reference{"transaction.produce-attempt", "authored"}
	txProduceAttemptInTx = reference{"transaction.produce-attempt-in-transaction", "authored"}
	txCommitSucceeded    = reference{"transaction.commit-attempt-succeeded", "authored"}
	txCommitRefused      = reference{"transaction.commit-attempt-refused", "authored"}
	txAbandonAbort       = reference{"transaction.abandon-with-abort", "authored"}
)

func TestEquivalence_theRemainingTransactionVariantsAreJudgedLikeTheJavaLocalBindingJudgesThem(t *testing.T) {
	s := connect(t)
	update := os.Getenv("KESTREL_UPDATE_EQUIVALENCE") != ""
	cases := []struct {
		file       string
		experiment reference
		definition string
		unreported bool
	}{
		{"tx-produce-attempt", txProduceAttempt, "tx-produce-attempt", false},
		{"tx-produce-attempt-unreported", txProduceAttempt, "tx-produce-attempt", true},
		{"tx-produce-attempt-in-transaction", txProduceAttemptInTx, "tx-produce-attempt-in-transaction", false},
		{"tx-produce-attempt-in-transaction-unreported", txProduceAttemptInTx, "tx-produce-attempt-in-transaction", true},
		{"tx-commit-attempt-succeeded", txCommitSucceeded, "tx-commit-attempt-succeeded", false},
		{"tx-commit-attempt-succeeded-unreported", txCommitSucceeded, "tx-commit-attempt-succeeded", true},
		{"tx-commit-attempt-refused", txCommitRefused, "tx-commit-attempt-refused", false},
		{"tx-commit-attempt-refused-unreported", txCommitRefused, "tx-commit-attempt-refused", true},
		{"tx-abandon-with-abort", txAbandonAbort, "tx-abandon-with-abort", false},
		{"tx-abandon-with-abort-unreported", txAbandonAbort, "tx-abandon-with-abort", true},
	}
	for i, c := range cases {
		binding := rb.NewConsumerClient(rb.ConsumerHonest).Binding()
		if c.unreported {
			binding = rb.Unreported(binding)
		}
		d := loadDefinition(t, c.definition)
		run := s.createBound(t, fmt.Sprintf("tx-variants-%d", i), d, binding.Declaration("consumer-client", "1.0.0"))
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
