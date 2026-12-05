// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func fetchRuleOnBroker(id string, broker *uint32, code int32) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{ApiKey: int32(kmsg.Fetch), BrokerId: broker, OccurrenceNth: 1,
			OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(code),
	}
}

// Given a partition led by one broker and followed by another, and a rule that fails a Fetch with an error when the LEADER received it, when
// both brokers are asked, then the follower's answer is the cluster's own and does not count towards the rule, and the leader's is the
// error (ORKA: set-preferred-read-replica on the leader's answers only). A rule that names no broker is the rule as it was.
func TestARuleThatNamesABrokerActsOnTheRequestsThatBrokerReceivedAndOnNoOtherBrokersRequests(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	addrs := started.BootstrapAddresses
	leader := metadataOf(t, addrs[0]).Topics[0].Partitions[0].Leader
	follower := (leader + 1) % 3
	if err := h.setFollowers("t", 0, uint32(follower)); err != nil {
		t.Fatal(err)
	}
	onLeader := uint32(leader)
	h.arm("s1", fetchRuleOnBroker("leader-only", &onLeader, 29))

	if got := fetchError(t, addrs[follower]); got != 0 {
		t.Fatalf("the follower's answer is untouched: %d", got)
	}
	if got := fetchError(t, addrs[leader]); got != 29 {
		t.Fatalf("the leader's answer is the error: %d", got)
	}
	if got := fetchError(t, addrs[leader]); got != 0 {
		t.Fatalf("the rule fires once: %d", got)
	}
	matched := 0
	h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if ev.GetRuleMatched() != nil {
			matched++
		}
		return ev.GetFaultApplied() != nil
	})
	if matched != 1 {
		t.Fatalf("only the leader's Fetch matched the rule (the follower's was never matched): %d", matched)
	}
}

// A broker predicate on an API the backend has no proof for is refused naming the exact cell, and a broker id that does not fit is refused.
func TestABrokerPredicateOnAnApiWithoutItsCellIsRefusedNamingTheExactId(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(3, nil))
	one := uint32(1)
	rule := &wire.FaultRule{RuleId: "m", Selector: &wire.RequestSelector{ApiKey: int32(kmsg.Metadata), BrokerId: &one, OccurrenceNth: 1,
		OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase: wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND,
		Action: &wire.RuleAction{Action: &wire.RuleAction_PatchResponse_{PatchResponse: &wire.RuleAction_PatchResponse{
			Patches: []*wire.RuleAction_PatchResponse_Patch{setThrottle(1)}}}}}
	var trailer metadata.MD
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected the rule to be refused, got %v", err)
	}
	detail := typed(t, err, trailer)
	found := false
	for _, id := range detail.MissingCapabilityIds {
		if id == "fault.match.api-3.broker" {
			found = true
		}
	}
	if !found {
		t.Fatalf("the refusal names fault.match.api-3.broker: %v", detail)
	}
	huge := uint32(1 << 31)
	_, err = h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: fetchRuleOnBroker("big", &huge, 29)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("a broker id that does not fit an int32: %v, want InvalidArgument", err)
	}
}

// A Heartbeat rule may select the serving broker: the heartbeat goes to the group's coordinator, and a scenario that moves one group's
// coordinator must be able to fault the old coordinator's answer without touching the others (ORKA: G-19, G-10). The cell is advertised for
// API 12, so arming such a rule is not refused for a missing broker cell.
func TestAHeartbeatRuleMayNameABrokerWithoutBeingRefusedForAMissingBrokerCell(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(3, nil))
	one := uint32(1)
	rule := &wire.FaultRule{RuleId: "hb", Selector: &wire.RequestSelector{ApiKey: int32(kmsg.Heartbeat), BrokerId: &one, OccurrenceNth: 1,
		OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase: wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, Action: returnError(16)}
	var trailer metadata.MD
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
	if status.Code(err) == codes.FailedPrecondition {
		for _, id := range typed(t, err, trailer).MissingCapabilityIds {
			if id == "fault.match.api-12.broker" {
				t.Fatalf("the Heartbeat broker cell is advertised: %v", err)
			}
		}
	}
}
