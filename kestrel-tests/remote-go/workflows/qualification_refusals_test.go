// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"strconv"
	"strings"
	"testing"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	rb "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/reference-binding"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The recipes a team's consumer application cannot perform with the client it is built on, and the operation each needs that the application does not declare. A recipe that
// needs one is refused before anything is provisioned, with the operation named: never run on a substitute and never counted as qualified.
//
//   - The external runtimes (a named client library at a named version: the Kafka Java client 4.1.2 and 3.7.0, librdkafka's kcat, Sarama) are the subject of those recipes. The
//     application is built on franz-go, which is none of them, so performing them would qualify another client while claiming the named one.
//   - The throttle the native producer observed is a per-request observation of the client's own produce path, which the application's client does not expose.
//   - The controller exchange creates topics through the controller the cluster advertises and reads the controller the Metadata of a fresh connection advertises, both of which the
//     application does not perform.
var unperformable = []struct {
	recipe reference
	needs  string
}{
	{reference{"client.java4-broker-roll", "2"}, "ExternalOpen"},
	{reference{"client.java37-broker-roll", "2"}, "ExternalOpen"},
	{reference{"client.librdkafka-broker-roll", "2"}, "ExternalOpen"},
	{reference{"client.sarama-broker-roll", "2"}, "ExternalOpen"},
	{reference{"client.throttle-response-and-recovery", "4"}, "NativeTimedProduce"},
	{reference{"metadata.controller-advertisement-follow", "1"}, "ControllerExchange"},
	// the scoped topic exchange declares an intervention checkpoint (the limited principal it needs on a SASL target) the application does not bind, which the application does not bind
	{reference{"authorization.scoped-topic-batch", "1"}, "intervention checkpoints"},
	// the recipes whose operations the application does not perform at all, refused with the operation it lacks (the exact reason is the operation's)
	{reference{"fetch.triggered-leader-move", "4"}, "PollNative"},
	// the reader of a keyed batch is a manual group consumer of a group nothing has committed for (#410), which is not an operation of the application (the keyed Produce itself is)
	{reference{"metadata.partition-growth-live-clients", "3"}, "PollProduced"},
}

// The transactional operations the application performs are those of a transactional group client (begin, consume-and-produce, resolve and recover, S24b) and of a transactional
// producer (begin, send inside the transaction, end, resolve within budgets, settle and recover with a fresh producer, S24d). The recipes of a transactional producer are no longer
// refused for the operations they need: each is established at preflight, and what the application does not perform as a plan asks is refused by name at the invocation
// (reference-binding/producertransaction_test.go), because a remote declaration is by operation only and cannot state a variant. The latest revision of each is the one asked.
var transactionalProducerRecipes = []string{
	"transaction.leader-crash-atomicity",
	"transaction.coordinator-restart-atomicity",
	"transaction.coordinator-restart-abort",
	"transaction.unknown-producer-recovery",
}

func TestQualification_theRecipesOfATransactionalProducerAreNoLongerRefusedForTheOperationsTheyNeed(t *testing.T) {
	s := connect(t)
	listed, err := remotev1.NewCatalogueClient(s.conn).ListScenarioDescriptors(s.ctx, &remotev1.ListScenarioDescriptorsRequest{RequiredFeatures: s.features(t)})
	if err != nil {
		t.Fatalf("listing the catalogue: %v", err)
	}
	latest := map[string]int{}
	for _, d := range listed.GetDescriptors() {
		if n, err := strconv.Atoi(d.GetRevision()); err == nil && n > latest[d.GetId()] {
			latest[d.GetId()] = n
		}
	}
	declaration := rb.NewConsumerClient(rb.ConsumerHonest).Binding().Declaration("consumer-client", "1.0.0")
	for _, id := range transactionalProducerRecipes {
		if latest[id] == 0 {
			t.Fatalf("the catalogue holds no %s", id)
		}
		if answer := s.preflightBound(t, s.instantiate(t, reference{id, strconv.Itoa(latest[id])}), declaration); answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_ESTABLISHED {
			t.Fatalf("%s is performed by the application, not refused: %v", id, answer)
		}
	}
}

func TestQualification_aRecipeTheConsumerApplicationCannotPerformWithItsClientIsRefusedAtPreflightNamingTheOperationItLacks(t *testing.T) {
	s := connect(t)
	declaration := rb.NewConsumerClient(rb.ConsumerHonest).Binding().Declaration("consumer-client", "1.0.0")
	for _, c := range unperformable {
		answer := s.preflightBound(t, s.instantiate(t, c.recipe), declaration)
		if answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || answer.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
			answer.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
			t.Fatalf("%s is refused as Unsupported at PREFLIGHT: %v", c.recipe.id, answer)
		}
		if !strings.Contains(answer.String(), c.needs) {
			t.Fatalf("%s: the refusal names the operation the application lacks (%s): %v", c.recipe.id, c.needs, answer)
		}
	}
}

// The unknown-producer recovery asks that the commit not be retried, which the application's Go client (franz-go retries a retriable commit error itself and offers no per-call way to
// stop it) cannot do as asked: the run ends at the resolution with the refusal named, before the resolution is made, and is never run on a substitute. The Java application's client honours the policy
// and qualifies the recipe (ConsumerBindingWorkflowTest).
func TestQualification_aResolutionThatAsksForNoCommitRetryEndsOnTheGoApplicationAtTheInvocation(t *testing.T) {
	s := connect(t)
	binding := rb.NewConsumerClient(rb.ConsumerHonest).Binding()
	declaration := binding.Declaration("consumer-client", "1.0.0")
	run := s.createBound(t, "unknown-producer-no-retry", s.instantiate(t, unknownProducerTransaction), declaration)
	_ = s.serve(s.scenarios, run, binding, bs.NewJournal())
	result, _ := s.finish(t, run.ID)
	// the host reports a refusal at an invocation as the run's failure, with the binding's own words: the resolution was never made
	detail := result.GetOutcome().GetDetail()
	if !strings.Contains(detail, "unsupported") || !strings.Contains(detail, "not to be retried") {
		t.Fatalf("the run ends on the refusal, naming it: %v", result.GetOutcome())
	}
	if passed(result) {
		t.Fatalf("a refused resolution is never a pass: %v", result.GetOutcome())
	}
}
