// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func offsetCommitRule(id, group string, nth uint32, phase wire.RequestPhase, action *wire.RuleAction) *wire.FaultRule {
	topic, partition := "t", uint32(0)
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.OffsetCommit), Topic: &topic, Partition: &partition, Group: &group,
			OccurrenceNth: nth, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  phase,
		Action: action,
	}
}

// committer is a client that does not retry: what it reads is what the broker answered.
func committer(t *testing.T, addrs []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// commitOffset sends one OffsetCommit of offset for partition 0 of "t" as group, and returns the error code the
// broker answered for the partition.
func commitOffset(t *testing.T, cl *kgo.Client, group string, offset int64) int16 {
	t.Helper()
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation = group, -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.Topic = "t"
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Partition, rp.Offset = 0, offset
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetCommit of %s: %v", group, err)
	}
	return resp.(*kmsg.OffsetCommitResponse).Topics[0].Partitions[0].ErrorCode
}

// committed reads the offset group has committed for partition 0 of "t" through OffsetFetch, -1 for none.
func committed(t *testing.T, cl *kgo.Client, group string) int64 {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	rt := kmsg.NewOffsetFetchRequestTopic()
	rt.Topic = "t"
	rt.Partitions = []int32{0}
	req.Topics = append(req.Topics, rt)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetFetch of %s: %v", group, err)
	}
	return resp.(*kmsg.OffsetFetchResponse).Topics[0].Partitions[0].Offset
}

const groupAuthorizationFailed = 30

// Given a rule that fails the 2nd OffsetCommit of group g1 with GROUP_AUTHORIZATION_FAILED before it is applied,
// when g2 commits, then g1 commits three times, then the first g1 commit succeeds, the second is answered with
// the error and does not move the committed offset, and the third succeeds again; g2 is never touched, and the
// trace shows the rule armed, matched and applied.
func TestAnErrorFaultFailsTheNthOffsetCommitOfOneGroupAndDoesNotApplyIt(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetCommitRule("fail-g1-second", "g1", 2, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(groupAuthorizationFailed))}); err != nil {
		t.Fatal(err)
	}
	cl := committer(t, started.BootstrapAddresses)

	if code := commitOffset(t, cl, "g2", 100); code != 0 {
		t.Fatalf("another group is untouched, got error %d", code)
	}
	if code := commitOffset(t, cl, "g1", 5); code != 0 {
		t.Fatalf("the first commit of g1 is not the 2nd, got error %d", code)
	}
	if code := commitOffset(t, cl, "g1", 9); code != groupAuthorizationFailed {
		t.Fatalf("the 2nd commit of g1 must be answered with %d, got %d", groupAuthorizationFailed, code)
	}
	if offset := committed(t, cl, "g1"); offset != 5 {
		t.Fatalf("a failed commit is not applied: g1 committed %d, want 5", offset)
	}
	if code := commitOffset(t, cl, "g1", 9); code != 0 {
		t.Fatalf("the rule fires once, so the next commit is applied, got error %d", code)
	}
	if offset := committed(t, cl, "g1"); offset != 9 {
		t.Fatalf("g1 committed %d, want 9", offset)
	}
	if offset := committed(t, cl, "g2"); offset != 100 {
		t.Fatalf("g2 committed %d, want 100", offset)
	}

	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool { return ev.GetFaultApplied() != nil })
	var armed, matched bool
	for _, ev := range events {
		armed = armed || ev.GetRuleArmed() != nil
		matched = matched || ev.GetRuleMatched() != nil
	}
	applied := events[len(events)-1].GetFaultApplied()
	if !armed || !matched || applied.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY || applied.ActionKind != "return-error" {
		t.Fatalf("the trace must show RuleArmed, RuleMatched and FaultApplied(before apply, return-error): armed=%v matched=%v applied=%v", armed, matched, applied)
	}
}

// Given an OffsetCommit rule that asks for what the backend cannot prove, when it is armed, then it is refused
// naming exactly the missing capabilities, and nothing is armed.
func TestOffsetCommitRulesTheBackendCannotProveAreRefusedWithTheMissingIds(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for name, tc := range map[string]struct {
		rule *wire.FaultRule
		want string
	}{
		"an error answered after the commit was applied": {
			offsetCommitRule("after", "g1", 1, wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, returnError(groupAuthorizationFailed)),
			"fault.after-apply-before-response.error.api-8.code-30",
		},
		"an error code no contract proves": {
			offsetCommitRule("code", "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(99)),
			"fault.before-apply.error.api-8.code-99",
		},
		"a group on an API that carries none": {
			produceRuleForGroup("g1"),
			"fault.match.api-0.group",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var trailer metadata.MD
			_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: tc.rule}, grpc.Trailer(&trailer))
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("expected the rule to be refused, got %v", err)
			}
			detail := typed(t, err, trailer)
			if detail.Kind != wire.ControlError_KIND_CAPABILITY_MISSING || len(detail.MissingCapabilityIds) != 1 || detail.MissingCapabilityIds[0] != tc.want {
				t.Fatalf("expected CAPABILITY_MISSING for exactly %s, got %v", tc.want, detail)
			}
		})
	}
}

func produceRuleForGroup(group string) *wire.FaultRule {
	r := produceRule("grp", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))
	r.Selector.Group = &group
	return r
}

// The advertised OffsetCommit ids and what arming accepts must agree, so the backend never promises a rule it then
// refuses: every advertised code, the group predicate and observing.
func TestEveryAdvertisedOffsetCommitCapabilityIsOneARuleCanBeArmedWith(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for i, code := range capability.OffsetCommitErrorCodes {
		rule := offsetCommitRule(fmt.Sprintf("e%d", i), "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(int32(code)))
		if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
			t.Errorf("error code %d is advertised for OffsetCommit but cannot be armed: %v", code, err)
		}
	}
	observe := offsetCommitRule("o", "g1", 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		&wire.RuleAction{Action: &wire.RuleAction_Observe_{Observe: &wire.RuleAction_Observe{}}})
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: observe}); err != nil {
		t.Errorf("observing an OffsetCommit by group is advertised but cannot be armed: %v", err)
	}
}

// Given two overlapping rules on the same commit, when the commit arrives, then the earliest armed executes,
// whatever its error and whichever is listed or counted first; the later one is matched, visible, and applies
// nothing (ADR-0015 section 8). The order of arming decides, so the outcome is the same on every run.
func TestOverlappingRulesTheEarliestArmedWinsAndTheOtherIsOnlyMatched(t *testing.T) {
	for run := 0; run < 5; run++ {
		h := newHarness(t, control.Options{})
		started := h.start("s1", spec(1, nil))
		arm := func(id string, group string, code int32) {
			rule := offsetCommitRule(id, group, 1, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(code))
			if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
				t.Fatal(err)
			}
		}
		arm("first", "g1", 30)  // armed first: wins, although the second selects the same commit
		arm("second", "g1", 29) // armed second: matched, never applied
		cl := committer(t, started.BootstrapAddresses)

		if code := commitOffset(t, cl, "g1", 3); code != 30 {
			t.Fatalf("run %d: the earliest armed rule must decide the answer, got %d", run, code)
		}
		if code := commitOffset(t, cl, "g1", 3); code != 0 {
			t.Fatalf("run %d: both rules fired once, so the next commit is applied, got %d", run, code)
		}
		events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool { return ev.GetFaultApplied() != nil })
		matched := map[string]bool{}
		for _, ev := range events {
			if m := ev.GetRuleMatched(); m != nil {
				matched[m.RuleId] = true
			}
		}
		if applied := events[len(events)-1].GetFaultApplied(); applied.RuleId != "first" {
			t.Fatalf("run %d: FaultApplied must name the earliest armed rule, got %s", run, applied.RuleId)
		}
		if !matched["first"] || !matched["second"] {
			t.Fatalf("run %d: every matching rule is visible as matched: %v", run, matched)
		}
	}
}
