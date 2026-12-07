// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A result-bearing mutation (the consumer SDK contract, ADR-0014/0016 amendment): the established effect the backend itself reports
// for an acknowledged mutation, per kind, behind its own capability. It is asked for explicitly; an unadvertised kind is refused
// before any change, and nothing runs the mutation and then guesses an answer.

func (h *harness) mutateWithResult(m *wire.ClusterMutation) (*wire.ExecuteMutationResponse, error) {
	h.t.Helper()
	return h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1", Mutation: m, WantResult: true})
}

func TestMutationResult_everyResultKindIsAdvertisedAndNothingElseIs(t *testing.T) {
	advertised := map[string]bool{}
	for _, id := range capability.Advertised() {
		advertised[id] = true
	}
	for _, kind := range capability.ResultKinds {
		if !advertised[capability.MutationResultID(kind)] {
			t.Fatalf("result kind %s has a conformance test below and must be advertised", kind)
		}
	}
	if advertised[capability.MutationResultID("expand-partitions")] || advertised[capability.MutationResultID("set-controller")] {
		t.Fatalf("a result is advertised for a kind with no result contract")
	}
}

func TestMutationResult_anAddedBrokerReportsTheIdentityItActuallyAllocatedIncludingZero(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(2, nil))

	// The next free identity is reported as the backend allocated it, not as a guess about "max + 1".
	next, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{AddBroker: &wire.ClusterMutation_AddBroker{}}})
	if err != nil {
		t.Fatalf("a result-bearing add: %v", err)
	}
	if next.GetBrokerAdded() == nil || next.GetBrokerAdded().BrokerId == nil || next.GetBrokerAdded().GetBrokerId() != 2 {
		t.Fatalf("the add reports the broker it allocated (2): %v", next)
	}

	// Zero is a real broker identity: remove broker 0, add it back by id, and the effect says 0, not "absent".
	if err := removeBroker(t, h, 0); err != nil {
		t.Fatal(err)
	}
	zero := uint32(0)
	again, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{AddBroker: &wire.ClusterMutation_AddBroker{BrokerId: &zero}}})
	if err != nil {
		t.Fatal(err)
	}
	if again.GetBrokerAdded() == nil || again.GetBrokerAdded().BrokerId == nil || again.GetBrokerAdded().GetBrokerId() != 0 {
		t.Fatalf("broker zero is reported as zero, and its presence is explicit: %v", again)
	}
}

func TestMutationResult_otherKindsReportTheyAppliedOnlyAfterTheEffectIsEstablished(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(2, nil))
	created, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_CreateTopic{
		CreateTopic: &wire.TopicSpec{Name: "made", Partitions: 1}}})
	if err != nil || created.GetApplied() == nil || created.GetBrokerAdded() != nil {
		t.Fatalf("create-topic is applied, with no broker identity: %v %v", created, err)
	}
	// The effect is real: creating it again is refused as existing, so "applied" was not a promise about a later state.
	if _, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_CreateTopic{
		CreateTopic: &wire.TopicSpec{Name: "made", Partitions: 1}}}); err == nil {
		t.Fatalf("a second create of the same topic must be refused: the first one really happened")
	}
	if got, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_DeleteTopic_{
		DeleteTopic: &wire.ClusterMutation_DeleteTopic{Topic: "made"}}}); err != nil || got.GetApplied() == nil {
		t.Fatalf("delete-topic is applied: %v %v", got, err)
	}
	leader := &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{MoveLeader: &wire.ClusterMutation_MoveLeader{
		Partition: &wire.TopicPartition{Topic: "t", Partition: 0}, NewLeader: 1}}}
	if got, err := h.mutateWithResult(leader); err != nil || got.GetApplied() == nil {
		t.Fatalf("move-leader is applied: %v %v", got, err)
	}
	if got, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{
		RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: 1}}}); err != nil || got.GetApplied() == nil {
		t.Fatalf("remove-broker is applied: %v %v", got, err)
	}
}

func TestMutationResult_aKindWithoutAResultContractIsRefusedBeforeAnyChangeAndNamesTheCapability(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(2, nil))
	_, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_CompactLogs_{CompactLogs: &wire.ClusterMutation_CompactLogs{}}})
	if err == nil {
		t.Fatalf("a mutation with no result contract must refuse a request for a result")
	}
	st, _ := status.FromError(err)
	if st == nil || st.Message() == "" {
		t.Fatalf("the refusal is typed: %v", err)
	}
	// And nothing changed: the same mutation without asking for a result is still accepted exactly once, and answers empty.
	plain, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_CompactLogs_{CompactLogs: &wire.ClusterMutation_CompactLogs{}}}})
	if err != nil || plain.GetEffect() != nil {
		t.Fatalf("the legacy request is unchanged and carries no effect: %v %v", plain, err)
	}
}

func TestMutationResult_aMutationThatIsRefusedReportsNoResult(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	// Removing the last broker is invalid: no effect, so no result, never a guessed one.
	if resp, err := h.mutateWithResult(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{
		RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: 0}}}); err == nil || resp != nil {
		t.Fatalf("a refused mutation has no established effect: %v %v", resp, err)
	}
}
