// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"strings"
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// Registration and the managed-only identity refusal (#615). Actual operation-family qualification against Kafka is
// workflows/transaction_variants_equivalence_test.go (shared definitions and fixtures with the Java local binding).

func TestTheRemainingTransactionVariantsAreRegisteredAndObserveProducerIdentityIsRefusedByName(t *testing.T) {
	client := NewConsumerClient(ConsumerHonest)
	binding := client.Binding()
	for _, name := range []string{"produce_attempt", "commit_attempt", "abandon_transaction"} {
		if _, ok := binding.Operations[name]; !ok {
			t.Fatalf("%s must be registered on the consumer application", name)
		}
	}
	if problem := producerTransactionProblem(producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_CommitAttempt{CommitAttempt: &remotev1.ActorCommitAttempt{Actor: "writer", TimeoutMillis: 30000}}})); problem != "" {
		t.Fatalf("a transactional producer's CommitAttempt is performed: %s", problem)
	}
	if problem := producerTransactionProblem(producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_AbandonTransaction{AbandonTransaction: &remotev1.ActorAbandonTransaction{Actor: "writer", AttemptAbort: protoBool(false), TimeoutMillis: 5000}}})); problem != "" {
		t.Fatalf("a transactional producer's AbandonTransaction is performed: %s", problem)
	}
	observe := producerTxnCall(&remotev1.ActorAction{Kind: &remotev1.ActorAction_ObserveProducerIdentity{ObserveProducerIdentity: &remotev1.ActorWait{Actor: "writer", TimeoutMillis: 5000}}})
	if problem := producerTransactionProblem(observe); !strings.Contains(problem, "does not observe producer identity") {
		t.Fatalf("ObserveProducerIdentity is refused by name: %q", problem)
	}
	if _, err := binding.Operations["observe_producer_identity"](context.Background(), observe); !errors.Is(err, bs.ErrUnsupported) || !strings.Contains(err.Error(), "does not observe producer identity") {
		t.Fatalf("the refusal comes before any effect: %v", err)
	}
	client.releaseClients()
}

func protoBool(v bool) *bool { return &v }
