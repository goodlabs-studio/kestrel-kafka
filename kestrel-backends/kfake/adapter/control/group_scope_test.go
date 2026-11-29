// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// offsetFetchGroupsRule selects OffsetFetch requests that name group, of any topic.
func offsetFetchGroupsRule(id, group string, phase wire.RequestPhase, action *wire.RuleAction) *wire.FaultRule {
	return &wire.FaultRule{
		RuleId: id,
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.OffsetFetch), Group: &group,
			OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  phase,
		Action: action,
	}
}

type groupAnswer struct {
	code   int16
	offset int64 // -1: the entry reports no offset for t-0
}

// fetchGroups sends ONE OffsetFetch naming groups in order (a batched version 8 request) and returns the answer's group order and
// each group's entry, read as encoded.
func fetchGroups(t *testing.T, cl *kgo.Client, groups ...string) ([]string, map[string]groupAnswer) {
	t.Helper()
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Version = 8
	for _, name := range groups {
		rg := kmsg.NewOffsetFetchRequestGroup()
		rg.Group = name
		rt := kmsg.NewOffsetFetchRequestGroupTopic()
		rt.Topic = "t"
		rt.Partitions = []int32{0}
		rg.Topics = append(rg.Topics, rt)
		req.Groups = append(req.Groups, rg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cl.Request(ctx, req)
	if err != nil {
		t.Fatalf("OffsetFetch: %v", err)
	}
	var order []string
	out := map[string]groupAnswer{}
	for _, g := range resp.(*kmsg.OffsetFetchResponse).Groups {
		order = append(order, g.Group)
		a := groupAnswer{code: g.ErrorCode, offset: -1}
		for _, tp := range g.Topics {
			for _, p := range tp.Partitions {
				if p.Partition == 0 {
					a.offset = p.Offset
				}
			}
		}
		out[g.Group] = a
	}
	return order, out
}

func groupScopeHarness(t *testing.T) (*harness, *kgo.Client) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7}})
	cl := committer(t, started.BootstrapAddresses)
	for i, g := range []string{"ga", "gb", "gc"} {
		if code := commitOffset(t, cl, g, int64(10+i)); code != 0 {
			t.Fatalf("seed commit of %s: %d", g, code)
		}
	}
	return h, cl
}

// Given a rule that selects group gb and answers the entry of the selected group with COORDINATOR_LOAD_IN_PROGRESS (a
// per-group error), when ONE OffsetFetch names ga, gb and gc, then the rule matches (the group is among the request's groups),
// the answer reports gb's entry with the error and no offset, ga and gc report their genuine offsets, the order of the request is
// kept, the request counted once, and the next request is untouched.
func TestAGroupSelectorMatchesABatchedOffsetFetchAndFailsOnlyThatGroupsEntry(t *testing.T) {
	h, cl := groupScopeHarness(t)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("pe", "gb", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(14))}); err != nil {
		t.Fatal(err)
	}

	order, got := fetchGroups(t, cl, "ga", "gb", "gc")

	if len(order) != 3 || order[0] != "ga" || order[1] != "gb" || order[2] != "gc" {
		t.Fatalf("the answer keeps the order of the request: %v", order)
	}
	if got["gb"].code != 14 || got["gb"].offset != -1 {
		t.Fatalf("gb reports the error and no offset: %+v", got["gb"])
	}
	if got["ga"].code != 0 || got["ga"].offset != 10 || got["gc"].code != 0 || got["gc"].offset != 12 {
		t.Fatalf("the other groups report their own offsets: %+v", got)
	}
	_, again := fetchGroups(t, cl, "ga", "gb", "gc")
	if again["gb"].code != 0 || again["gb"].offset != 11 {
		t.Fatalf("the rule fired once, so the next request is untouched: %+v", again["gb"])
	}
	events := h.collectUntil("s1", isApplied)
	applied := events[len(events)-1].GetFaultApplied()
	if applied.GetActionKind() != "return-partition-error" {
		t.Fatalf("the trace records the per-group error: %v", applied)
	}
}

// A rule that selects a group the request does not name never matches it, and a group named only as the last of the batch is found
// (the selector is not limited to the first group).
func TestAGroupSelectorOfAGroupTheBatchDoesNotNameNeverMatches(t *testing.T) {
	h, cl := groupScopeHarness(t)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("absent", "gz", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(14))}); err != nil {
		t.Fatal(err)
	}
	_, got := fetchGroups(t, cl, "ga", "gb", "gc")
	for g, a := range got {
		if a.code != 0 {
			t.Fatalf("%s: a rule of a group the request does not name acted on it: %+v", g, a)
		}
	}
}

// A whole-request error selected by one group of a batch answers every group of the request: the request is the unit of a
// ReturnError, and a per-group error is the partial error.
func TestAWholeRequestErrorSelectedByAGroupOfABatchAnswersEveryGroup(t *testing.T) {
	h, cl := groupScopeHarness(t)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("whole", "gc", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, &wire.RuleAction{
			Action: &wire.RuleAction_ReturnError_{ReturnError: &wire.RuleAction_ReturnError{ErrorCode: 14}}})}); err != nil {
		t.Fatal(err)
	}
	_, got := fetchGroups(t, cl, "ga", "gb", "gc")
	for g, a := range got {
		if a.code != 14 {
			t.Fatalf("%s: every group of the request carries the error: %+v", g, a)
		}
	}
}

// A per-group error whose selected group is the whole of the request is the full error of that group.
func TestAPerGroupErrorOnABatchOfOneGroupIsThatGroupsError(t *testing.T) {
	h, cl := groupScopeHarness(t)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("one", "gb", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(15))}); err != nil {
		t.Fatal(err)
	}
	_, got := fetchGroups(t, cl, "gb")
	if got["gb"].code != 15 {
		t.Fatalf("gb reports the error: %+v", got["gb"])
	}
}
