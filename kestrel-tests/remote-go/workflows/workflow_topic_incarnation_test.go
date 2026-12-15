// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"strings"
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The consumer application that performs the topic incarnation recipe over the remote surface (#525, S24c): an exact Metadata that names the topic's identity, the Fetch addressed by that
// identity (v13, with the extent it reports), the native offset lookup and the identity pointer the application keeps at each checkpoint (the product action the plan declares as an
// intervention). The Java application is held to the same judgments by TopicIncarnationClientTest.

var topicIncarnation = reference{"metadata.topic-incarnation", "5"}

func pointerChoices() []*remotev1.InterventionBinding {
	return []*remotev1.InterventionBinding{
		{Checkpoint: "old-pointer", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: rb.PersistTopicIdentity},
		{Checkpoint: "new-pointer", Mode: remotev1.InterventionMode_INTERVENTION_MODE_EXTERNAL, ActionId: rb.PersistTopicIdentity},
	}
}

func (s *session) runTopicIncarnation(t *testing.T, key string, app *rb.ConsumerClient, binding *bs.Binding) *remotev1.Run {
	t.Helper()
	declaration := binding.Declaration("consumer-client", "1.0.0", pointerChoices()...)
	run := s.createBound(t, key, s.instantiate(t, topicIncarnation), declaration)
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	<-ended
	return result
}

func TestTopicIncarnation_TheApplicationAddressesTheRetiredAndTheCurrentIncarnationByIdentityAndKeepsItsPointersAndTheRecipePasses(t *testing.T) {
	s := connect(t)
	app := rb.NewConsumerClient(rb.ConsumerHonest)
	result := s.runTopicIncarnation(t, "topic-incarnation-honest", app, app.Binding())
	if !passed(result) {
		t.Fatalf("the application performs the recipe and every obligation holds: %v", result.GetOutcome())
	}
	pointers := app.Pointers()
	if len(pointers) != 2 || !strings.HasPrefix(pointers[0], "old-pointer=") || !strings.HasPrefix(pointers[1], "new-pointer=") {
		t.Fatalf("the application kept a pointer at each of its two checkpoints: %v", pointers)
	}
	if strings.TrimPrefix(pointers[0], "old-pointer=") == strings.TrimPrefix(pointers[1], "new-pointer=") || len(strings.TrimPrefix(pointers[0], "old-pointer=")) != 32 {
		t.Fatalf("the pointers name two incarnations of the topic: %v", pointers)
	}
}

func TestTopicIncarnation_AnApplicationThatMisreportsTheExactReadOrTheFetchItNeverSentIsFailedAndOneThatNamesAnotherIdentityIsInvalidNeverAPass(t *testing.T) {
	s := connect(t)
	failed, invalid := remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_FAILED, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID
	for _, defect := range []struct {
		name   string
		defect rb.ConsumerDefect
		kinds  []remotev1.RunOutcomeKind
	}{
		// a refused Fetch reported as accepted: the broker's own evidence says otherwise
		{"accepts-every-read", rb.AcceptsEveryRead, []remotev1.RunOutcomeKind{failed}},
		// a Fetch that was never sent leaves no request in the window the evidence is read over: the claim cannot be decided, which is never a pass
		{"fetches-nothing", rb.FetchesNothing, []remotev1.RunOutcomeKind{failed, invalid}},
		// a receipt that names the identity of another incarnation than the Metadata it answers reported is not an observation of that Fetch: admission refuses it
		{"reports-the-current-topic-id", rb.ReportsTheCurrentTopicID, []remotev1.RunOutcomeKind{invalid}},
	} {
		app := rb.NewConsumerClient(defect.defect)
		result := s.runTopicIncarnation(t, "topic-incarnation-"+defect.name, app, app.Binding())
		allowed := false
		for _, kind := range defect.kinds {
			allowed = allowed || result.GetOutcome().GetKind() == kind
		}
		if !allowed || passed(result) {
			t.Fatalf("%s ends %v, want one of %v, and is never a pass: %v", defect.name, result.GetOutcome().GetKind(), defect.kinds, result.GetOutcome())
		}
	}
}

func TestTopicIncarnation_AnApplicationThatReportsNothingIsInvalidNeverAPass(t *testing.T) {
	s := connect(t)
	app := rb.NewConsumerClient(rb.ConsumerHonest)
	result := s.runTopicIncarnation(t, "topic-incarnation-unreported", app, rb.Unreported(app.Binding()))
	outcomeIs(t, result, remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_INVALID)
}

func TestTopicIncarnation_TheCheckpointsNeedAnExplicitChoiceAndAProductActionTheApplicationRegistered(t *testing.T) {
	s := connect(t)
	binding := rb.NewConsumerClient(rb.ConsumerHonest).Binding()
	d := s.instantiate(t, topicIncarnation)
	if answer := s.preflightBound(t, d, binding.Declaration("consumer-client", "1.0.0")); answer.GetStatus() == remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("checkpoints with no explicit choice are not established: %v", answer)
	}
	if answer := s.preflightBound(t, d, binding.Declaration("consumer-client", "1.0.0", pointerChoices()...)); answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
		t.Fatalf("the application's own product action at each checkpoint is established: %v", answer)
	}
	// an action the application never registered is not a product action it can perform: the declaration names it, the application answers that it has none, and the run is never a pass
	foreign := pointerChoices()
	foreign[0].ActionId = "restart-the-application"
	run := s.createBound(t, "topic-incarnation-foreign", d, binding.Declaration("consumer-client", "1.0.0", foreign...))
	ended := s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	<-ended
	if passed(result) || result.GetOutcome().GetKind() == remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_PASSED || !strings.Contains(result.GetOutcome().String(), "restart-the-application") {
		t.Fatalf("an intervention the application does not register ends the run by name and is never a pass: %v", result.GetOutcome())
	}
}
