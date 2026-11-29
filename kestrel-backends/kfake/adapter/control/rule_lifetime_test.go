// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func lifetimeRule(id string, nth uint32, times int32) *wire.FaultRule {
	rule := produceRule(id, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, returnError(10))
	rule.Selector.OccurrenceNth = nth
	rule.Selector.OccurrenceTimes = &times
	return rule
}

func countApplied(events []*wire.ScenarioEvent) (matched, applied int) {
	for _, ev := range events {
		if ev.GetRuleMatched() != nil {
			matched++
		}
		if ev.GetFaultApplied() != nil {
			applied++
		}
	}
	return
}

// Given a rule that fails 2 Produces from the 2nd on, when a client produces five times, then the 1st, 4th and 5th are
// acknowledged, the 2nd and 3rd are told MESSAGE_TOO_LARGE, and the trace shows the rule matched and applied exactly twice.
func TestACountedRuleFiresForTheNextNMatchingRequestsAndThenStops(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: lifetimeRule("counted", 2, 2)}); err != nil {
		t.Fatal(err)
	}
	producer := newProducer(t, started.BootstrapAddresses)

	var failed []int
	for i := 1; i <= 5; i++ {
		if err := produce(producer, "v"); err != nil {
			if !errors.Is(err, kerr.MessageTooLarge) {
				t.Fatalf("produce %d: an unexpected error %v", i, err)
			}
			failed = append(failed, i)
		}
	}

	if len(failed) != 2 || failed[0] != 2 || failed[1] != 3 {
		t.Fatalf("exactly the 2nd and 3rd Produce fail: %v", failed)
	}
	// Read until the 5th Produce was observed: the rule's whole life is in the trace by then.
	produces := 0
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if r := ev.GetRequestObserved(); r != nil && r.GetApiKey() == 0 {
			produces++
		}
		return produces == 5
	})
	if matched, applied := countApplied(events); matched != 2 || applied != 2 {
		t.Fatalf("the rule matched and applied exactly twice: %d matched, %d applied", matched, applied)
	}
}

// Given a persistent rule, when a client produces three times, then every Produce fails and the rule is still armed; once it is
// disarmed the next Produce is acknowledged.
func TestAPersistentRuleFiresForEveryMatchingRequestUntilItIsDisarmed(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: lifetimeRule("forever", 1, -1)}); err != nil {
		t.Fatal(err)
	}
	producer := newProducer(t, started.BootstrapAddresses)

	for i := 1; i <= 3; i++ {
		if err := produce(producer, "v"); !errors.Is(err, kerr.MessageTooLarge) {
			t.Fatalf("produce %d must fail while the rule is armed: %v", i, err)
		}
	}
	if _, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "forever"}); err != nil {
		t.Fatal(err)
	}
	if err := produce(producer, "v"); err != nil {
		t.Fatalf("a disarmed rule fires no more: %v", err)
	}
}

// A hold or a mutation trigger fires once, so a repeating one is refused before anything is armed; so is a count below -1 or of 0.
func TestARepeatingHoldOrAnInvalidCountIsRefusedBeforeAnythingIsArmed(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	hold := produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, &wire.RuleAction{
		Action: &wire.RuleAction_HoldRequest_{HoldRequest: &wire.RuleAction_HoldRequest{}}})
	three := int32(3)
	hold.Selector.OccurrenceTimes = &three
	for name, rule := range map[string]*wire.FaultRule{
		"a repeating hold": hold,
		"a count of zero":  lifetimeRule("zero", 1, 0),
		"a count below -1": lifetimeRule("low", 1, -2),
	} {
		var trailer metadata.MD
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}, grpc.Trailer(&trailer))
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s must be refused as invalid: %v", name, err)
		}
	}
}
