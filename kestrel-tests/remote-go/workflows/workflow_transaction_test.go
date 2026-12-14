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

// The consumer-bound qualification of the transaction recipe over the remote API (#525, S14): a small ledger on an unmodified Kafka client registers
// the transaction operations it can perform, the host selects and sequences the recipe, and the ledger reports the transitions it really made.

var transactionRecipe = reference{"transaction.commit-abort-record-visibility", "8"}

func TestWorkflowBind_ALedgerPerformsTheTransactionRecipeAndReportsTheTransitionsItMade(t *testing.T) {
	s := connect(t)
	ledger := rb.NewLedgerWriter()
	binding := ledger.Binding()
	declaration := binding.Declaration("ledger-writer", "1.0.0")
	d := s.instantiate(t, transactionRecipe)
	if pre := s.preflightBound(t, d, declaration); pre.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the registered transaction operations perform the plan: %v", pre)
	}
	run := s.createBound(t, "bind-transaction", d, declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if !passed(result) {
		t.Fatalf("a ledger that commits what it is told to commit and aborts what it is told to abort passes on the broker's own evidence: %v", result.GetOutcome())
	}
	if err := <-ended; err != nil {
		t.Fatalf("the binding was served to its end: %v", err)
	}
}

func TestWorkflowBind_ALedgerThatBeginsItsTransactionWithoutSayingSoIsInvalidAndNeverAPass(t *testing.T) {
	s := connect(t)
	binding := rb.NewLedgerWriter().BeginsLazily().Binding()
	declaration := binding.Declaration("ledger-writer", "1.0.0")
	d := s.instantiate(t, transactionRecipe)
	run := s.createBound(t, "bind-transaction-lazy", d, declaration)
	_ = s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	if passed(result) {
		t.Fatalf("a begin that was performed and never reported is a skipped operation, never a pass: %v", result.GetOutcome())
	}
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}
