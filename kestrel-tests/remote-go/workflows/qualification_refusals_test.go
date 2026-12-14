// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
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
	// the scoped topic exchange declares an intervention checkpoint (the limited principal it needs on a SASL target) the application does not bind, and the paired protocol probe is not yet an operation of the application
	{reference{"authorization.scoped-topic-batch", "1"}, "intervention checkpoints"},
	{reference{"protocol.unknown-tag-equivalence", "1"}, "ProtocolProbePair"},
	// the recipes whose operations the application does not perform at all, refused with the operation it lacks (the exact reason is the operation's)
	{reference{"metadata.topic-incarnation", "5"}, "intervention checkpoints"},
	{reference{"fetch.triggered-leader-move", "4"}, "PollNative"},
	{reference{"transaction.overlapping-init-fencing", "6"}, "StartTransactionInit"},
	{reference{"consumer.transactional-offset-stability", "4"}, "StageTransactionalOffset"},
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
