// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func moveLeaderAction(topic string, partition, node uint32) *wire.RuleAction {
	return &wire.RuleAction{Action: &wire.RuleAction_ApplyMutation_{ApplyMutation: &wire.RuleAction_ApplyMutation{
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_MoveLeader_{MoveLeader: &wire.ClusterMutation_MoveLeader{
			Partition: &wire.TopicPartition{Topic: topic, Partition: partition}, NewLeader: node}}}}}}
}

func leaderOf(t *testing.T, cl *kgo.Client, topic string) int32 {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = &topic
	req.Topics = append(req.Topics, rt)
	resp, err := cl.Request(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp.(*kmsg.MetadataResponse).Topics[0].Partitions[0].Leader
}

// Given a rule that moves the leader of t-0 when the 2nd Produce of the partition is handled, when a client produces three
// times, then every Produce is acknowledged natively, the move happens after the 2nd one was handled and before its response
// is written, FaultApplied is recorded when it completed (the barrier) and exactly once, and the leader is the target
// afterwards.
func TestTheNthProduceTriggersALeaderMoveThatCompletesAfterItsResponseAndIsRecordedOnce(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	cl, err := kgo.NewClient(kgo.SeedBrokers(started.BootstrapAddresses...), kgo.DefaultProduceTopic("t"),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(5))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	before := leaderOf(t, cl, "t")
	target := uint32((before + 1) % 3)

	rule := produceRule("move-on-second", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveLeaderAction("t", 0, target))
	rule.Selector.OccurrenceNth = 2
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := produce(cl, "v"); err != nil {
			t.Fatalf("produce %d is handled natively whatever the trigger does: %v", i+1, err)
		}
	}

	// Read until the response of the request that claimed the trigger: its FaultApplied must be there already.
	var claimed string
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if fa := ev.GetFaultApplied(); fa != nil {
			claimed = fa.GetRequestId()
		}
		r := ev.GetResponseWritten()
		return claimed != "" && r != nil && r.GetRequestId() == claimed
	})
	if after := leaderOf(t, cl, "t"); uint32(after) != target {
		t.Fatalf("the leader must be %d once the trigger completed, it is %d (was %d)", target, after, before)
	}
	var applied *wire.ScenarioEvent
	responses := map[string]int64{}
	for _, ev := range events {
		if r := ev.GetResponseWritten(); r != nil {
			responses[r.GetRequestId()] = ev.GetSequence()
		}
		if ev.GetFaultApplied() != nil {
			applied = ev
		}
	}
	fa := applied.GetFaultApplied()
	if fa.GetActionKind() != "apply-mutation" || fa.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY {
		t.Fatalf("the completion is recorded as the rule's FaultApplied: %v", fa)
	}
	if seq, ok := responses[fa.GetRequestId()]; !ok || seq < applied.GetSequence() {
		t.Fatalf("the response of the request that claimed the trigger is written only after the move completed, so its FaultApplied "+
			"precedes it (response at %d, fault at %d)", seq, applied.GetSequence())
	}
	count := 0
	for _, ev := range h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetSequence() > applied.GetSequence()
	}) {
		if ev.GetFaultApplied() != nil {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("the trigger is claimed once: %d FaultApplied", count)
	}
}

// A mutation rule for a kind the backend cannot trigger, or at a phase it does not offer, is refused naming the exact id.
func TestAMutationRuleTheBackendCannotTriggerIsRefusedNamingTheExactId(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(3, nil))
	rehash := &wire.RuleAction{Action: &wire.RuleAction_ApplyMutation_{ApplyMutation: &wire.RuleAction_ApplyMutation{
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_RehashCoordinators_{RehashCoordinators: &wire.ClusterMutation_RehashCoordinators{}}}}}}
	for name, tc := range map[string]struct {
		rule *wire.FaultRule
		want string
	}{
		"a kind that is not triggered": {produceRule("a", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, rehash), "fault.before-apply.mutation.api-0.rehash-coordinators"},
		"a phase that is not offered":  {produceRule("b", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, moveLeaderAction("t", 0, 1)), "fault.after-apply-before-response.mutation.api-0.move-leader"},
	} {
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: tc.rule}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: expected the rule to be refused, got %v", name, err)
		}
		detail := typed(t, err, trailer)
		if len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != tc.want {
			t.Fatalf("%s: expected exactly %s, got %v", name, tc.want, detail)
		}
	}
}
