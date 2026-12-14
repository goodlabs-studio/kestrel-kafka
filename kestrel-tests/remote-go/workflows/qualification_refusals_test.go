// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"strconv"
	"strings"
	"testing"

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
	{reference{"metadata.topic-incarnation", "5"}, "intervention checkpoints"},
	{reference{"fetch.triggered-leader-move", "4"}, "PollNative"},
	{reference{"transaction.overlapping-init-fencing", "6"}, "StartTransactionInit"},
	{reference{"consumer.transactional-offset-stability", "4"}, "StageTransactionalOffset"},
}

// The transactional operations a transactional group client performs are begin, consume-and-produce, resolve and recover (S24b); it performs no settlement (the abort that
// follows a restoration of the cluster) and no explicit end of a transaction, which the recipes of a transactional producer need. Each of those recipes is refused before anything
// is provisioned, with the operation it lacks named. The latest revision of each is the one asked. (The Java application, which can say which kind of actor an operation is for,
// refuses a transactional producer's begin, resolution and recovery by name as well: a remote declaration is by operation only.)
var transactionRefusals = []struct {
	id    string
	names string
}{
	{"transaction.leader-crash-atomicity", "SettleTransaction"},
	{"transaction.coordinator-restart-atomicity", "SettleTransaction"},
	{"transaction.coordinator-restart-abort", "EndTransaction"},
	{"transaction.unknown-producer-recovery", "SettleTransaction"},
}

func TestQualification_theRecipesOfATransactionalProducerAreRefusedAtPreflightNamingTheOperationTheGroupClientLacks(t *testing.T) {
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
	for _, c := range transactionRefusals {
		if latest[c.id] == 0 {
			t.Fatalf("the catalogue holds no %s", c.id)
		}
		answer := s.preflightBound(t, s.instantiate(t, reference{c.id, strconv.Itoa(latest[c.id])}), declaration)
		if answer.GetStatus() != remotev1.PreflightStatus_PREFLIGHT_STATUS_REFUSED || answer.GetRefusalKind() != remotev1.RunOutcomeKind_RUN_OUTCOME_KIND_UNSUPPORTED ||
			answer.GetRefusal().GetStage() != remotev1.UnsupportedStage_UNSUPPORTED_STAGE_PREFLIGHT {
			t.Fatalf("%s is refused as Unsupported at PREFLIGHT: %v", c.id, answer)
		}
		if !strings.Contains(answer.String(), c.names) {
			t.Fatalf("%s: the refusal names why (%s): %v", c.id, c.names, answer)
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
