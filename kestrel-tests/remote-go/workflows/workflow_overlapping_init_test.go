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

// The consumer application that performs the overlapping initialization recipe over the remote surface (#525, S24c): an InitProducerId that it starts and leaves outstanding (its
// response is held by the broker's fault) while a second connection acquires the same transactional id and commits, the join of the older answer once it is released, and the probe of
// the identity the older initialization was issued for the writes it must not authorize. The Java application is held to the same judgments by OverlappingInitClientTest.

var overlappingInit = reference{"transaction.overlapping-init-fencing", "6"}

func (s *session) runOverlappingInit(t *testing.T, key string, binding *bs.Binding) *remotev1.Run {
	t.Helper()
	run := s.createBound(t, key, s.instantiate(t, overlappingInit), binding.Declaration("consumer-client", "1.0.0"))
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	<-ended
	return result
}

func TestOverlappingInit_TheApplicationLeavesTheOlderInitializationOutstandingJoinsItAndProbesTheIdentityItWasIssuedAndTheRecipePasses(t *testing.T) {
	s := connect(t)
	result := s.runOverlappingInit(t, "overlapping-init-honest", rb.NewConsumerClient(rb.ConsumerHonest).Binding())
	if !passed(result) {
		t.Fatalf("the application performs the recipe and every obligation holds: %v", result.GetOutcome())
	}
}

func TestOverlappingInit_AnApplicationThatSendsNoInitializationOrReportsNothingIsNeverAPass(t *testing.T) {
	s := connect(t)
	for _, defect := range []struct {
		name    string
		binding *bs.Binding
	}{
		{"sends-nothing", rb.NewConsumerClient(rb.SkipsTheTransactionRequest).Binding()},
		{"unreported", rb.Unreported(rb.NewConsumerClient(rb.ConsumerHonest).Binding())},
	} {
		result := s.runOverlappingInit(t, "overlapping-init-"+defect.name, defect.binding)
		kind := result.GetOutcome().GetKind()
		if passed(result) || (kind != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED && kind != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID) {
			t.Fatalf("%s is Failed or Invalid and never a pass: %v", defect.name, result.GetOutcome())
		}
	}
}
