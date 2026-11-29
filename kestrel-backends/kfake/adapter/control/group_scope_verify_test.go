// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Verification of the group scope (G21, slice 2, #56): a rule of group gb never alters ga or gc, witnessed by independent reads of the
// unaffected groups' state, and a request naming none of the rule's groups is unmatched (and does not consume the rule).

// A batch that names ga and gc only does not match the rule of gb: both answer genuinely, nothing is recorded as applied, and the rule is
// still armed, so the next batch that names gb fails gb alone while ga and gc are read independently, unchanged, before and after.
func TestABatchNamingNoneOfTheRulesGroupsIsUnmatchedAndTheRuleIsNotConsumed(t *testing.T) {
	h, cl := groupScopeHarness(t)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: offsetFetchGroupsRule("pe", "gb", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, partialErrorAction(14))}); err != nil {
		t.Fatal(err)
	}
	_, got := fetchGroups(t, cl, "ga", "gc")
	if got["ga"] != (groupAnswer{0, 10}) || got["gc"] != (groupAnswer{0, 12}) {
		t.Fatalf("a batch that does not name gb is answered genuinely: %+v", got)
	}
	_, hit := fetchGroups(t, cl, "gc", "gb", "ga")
	if hit["gb"].code != 14 || hit["gb"].offset != -1 {
		t.Fatalf("the rule was not consumed by the batch that did not name gb: %+v", hit)
	}
	if hit["ga"] != (groupAnswer{0, 10}) || hit["gc"] != (groupAnswer{0, 12}) {
		t.Fatalf("ga and gc are unchanged by the rule of gb: %+v", hit)
	}
	// Independent witnesses, by requests naming one group each (no rule is armed any more).
	for g, want := range map[string]int64{"ga": 10, "gb": 11, "gc": 12} {
		if got := committed(t, cl, g); got != want {
			t.Fatalf("the committed offset of %s is %d, want %d: no group's state was altered", g, got, want)
		}
	}
	events := h.collectUntil("s1", isApplied)
	if n := count(events, isMatched); n != 1 {
		t.Fatalf("the rule matched exactly one request (the batch that named gb): %d", n)
	}
}

// A whole-request error selected by gb on OffsetCommit (one group per request) fails gb's commit before it is applied; the commits of ga
// and gc, before and after, are acknowledged and applied, and the committed offsets read back independently are ga and gc advanced, gb not.
func TestARuleOfOneGroupNeverAltersTheCommitsOfTheOtherGroups(t *testing.T) {
	h, cl := groupScopeHarness(t)
	rule := &wire.FaultRule{
		RuleId: "gb-commit",
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.OffsetCommit), Group: func() *string { g := "gb"; return &g }(),
			OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(12),
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
	if code := commitOffset(t, cl, "ga", 20); code != 0 {
		t.Fatalf("ga is acknowledged: %d", code)
	}
	if code := commitOffset(t, cl, "gb", 21); code != 12 {
		t.Fatalf("gb is answered with the rule's error: %d", code)
	}
	if code := commitOffset(t, cl, "gc", 22); code != 0 {
		t.Fatalf("gc is acknowledged: %d", code)
	}
	for g, want := range map[string]int64{"ga": 20, "gb": 11, "gc": 22} {
		if got := committed(t, cl, g); got != want {
			t.Fatalf("committed offset of %s is %d, want %d (gb's failed commit was not applied, the others were)", g, got, want)
		}
	}
	if code := commitOffset(t, cl, "gb", 23); code != 0 {
		t.Fatalf("the rule fired once: gb's next commit is genuine: %d", code)
	}
}

// A FindCoordinator batch (version 4) is matched by any group it names: a rule of gb with a whole-request error answers every entry of
// the batch that names gb, and a batch that names only ga and gc is answered genuinely.
func TestAGroupSelectorMatchesABatchedFindCoordinatorByAnyGroupItNames(t *testing.T) {
	h, cl := groupScopeHarness(t)
	find := func(groups ...string) map[string]int16 {
		req := kmsg.NewPtrFindCoordinatorRequest()
		req.Version = 4
		req.CoordinatorType = 0
		req.CoordinatorKeys = groups
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]int16{}
		for _, c := range resp.(*kmsg.FindCoordinatorResponse).Coordinators {
			out[c.Key] = c.ErrorCode
		}
		return out
	}
	rule := &wire.FaultRule{
		RuleId: "gb-find",
		Selector: &wire.RequestSelector{
			ApiKey: int32(kmsg.FindCoordinator), Group: func() *string { g := "gb"; return &g }(),
			OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(15),
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}
	for g, code := range find("ga", "gc") {
		if code != 0 {
			t.Fatalf("a batch that does not name gb is genuine: %s %d", g, code)
		}
	}
	got := find("ga", "gb", "gc")
	if len(got) != 3 {
		t.Fatalf("one entry per group: %v", got)
	}
	for g, code := range got {
		if code != 15 {
			t.Fatalf("the whole request is answered with the error, %s: %d", g, code)
		}
	}
	for g, code := range find("ga", "gb", "gc") {
		if code != 0 {
			t.Fatalf("the rule fired once: %s %d", g, code)
		}
	}
}
