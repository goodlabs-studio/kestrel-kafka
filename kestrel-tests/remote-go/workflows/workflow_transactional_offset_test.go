// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The consumer application that performs the transactional offset recipe over the remote surface (#525, S24c): a classic group member that finds its coordinator, joins and syncs over its
// own connection, a transaction that stages an offset for the group, and the stable offset fetch that is answered UNSTABLE_OFFSET_COMMIT while the offset is pending and with the committed
// offset after the transaction ends. The Java application is held to the same judgments by TransactionalOffsetClientTest.

var transactionalOffset = reference{"consumer.transactional-offset-stability", "4"}

func (s *session) runTransactionalOffset(t *testing.T, key string, binding *bs.Binding) *remotev1.Run {
	t.Helper()
	run := s.createBound(t, key, s.instantiate(t, transactionalOffset), binding.Declaration("consumer-client", "1.0.0"))
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	<-ended
	return result
}

func TestTransactionalOffset_TheApplicationStagesAnOffsetInATransactionAndTheStableFetchWaitsItOutAndTheRecipePasses(t *testing.T) {
	s := connect(t)
	result := s.runTransactionalOffset(t, "transactional-offset-honest", rb.NewConsumerClient(rb.ConsumerHonest).Binding())
	if !passed(result) {
		t.Fatalf("the application performs the recipe and every obligation holds: %v", result.GetOutcome())
	}
}

func TestTransactionalOffset_AnApplicationThatReportsAPendingOffsetAsStableOrNeverStagesItOrReportsNothingIsNeverAPass(t *testing.T) {
	s := connect(t)
	for _, defect := range []struct {
		name    string
		binding *bs.Binding
	}{
		{"reports-a-pending-offset-as-stable", rb.NewConsumerClient(rb.ReportsAPendingOffsetAsStable).Binding()},
		{"stages-nothing", rb.NewConsumerClient(rb.StagesNothing).Binding()},
		{"unreported", rb.Unreported(rb.NewConsumerClient(rb.ConsumerHonest).Binding())},
	} {
		result := s.runTransactionalOffset(t, "transactional-offset-"+defect.name, defect.binding)
		kind := result.GetOutcome().GetKind()
		if passed(result) || (kind != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED && kind != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID) {
			t.Fatalf("%s is Failed or Invalid and never a pass: %v", defect.name, result.GetOutcome())
		}
	}
}
