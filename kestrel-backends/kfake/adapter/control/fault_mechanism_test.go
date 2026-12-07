// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/capability"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The typed fields of a FaultApplied (ADR-0006 section 5): the mechanism the executing code actually used, and the error origin
// only for a response injection the rule itself fabricated. Each is set where the code that did it runs, never derived from the
// action name, and absent means not reported.

func firstFaultApplied(t *testing.T, events []*wire.ScenarioEvent) *wire.ScenarioEvent_FaultApplied {
	t.Helper()
	for _, ev := range events {
		if ev.GetFaultApplied() != nil {
			return ev.GetFaultApplied()
		}
	}
	t.Fatalf("no FaultApplied was recorded: %v", events)
	return nil
}

func TestFaultMechanism_bothFieldsAreAdvertisedByTheBackendThatReportsThem(t *testing.T) {
	advertised := map[string]bool{}
	for _, id := range capability.Advertised() {
		advertised[id] = true
	}
	for _, id := range []string{capability.FaultMechanism, capability.FaultErrorOrigin} {
		if !advertised[id] {
			t.Fatalf("%s is reported on every FaultApplied this backend records and has a contract", id)
		}
	}
}

func TestFaultMechanism_aFabricatedErrorAnswerIsAResponseInjectionWithASyntheticOrigin(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("injected", wire.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE, returnError(notEnoughReplicasAfterAppend))}); err != nil {
		t.Fatal(err)
	}
	_ = produce(producer, "applied")
	fa := firstFaultApplied(t, h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool { return ev.GetResponseWritten() != nil && ev.GetResponseWritten().GetErrorCode() == notEnoughReplicasAfterAppend }))
	if fa.Mechanism == nil || fa.GetMechanism() != wire.FaultMechanism_FAULT_MECHANISM_RESPONSE_INJECTION {
		t.Fatalf("an answer the rule fabricated is a response injection: %v", fa)
	}
	if fa.ErrorOrigin == nil || fa.GetErrorOrigin() != wire.FaultErrorOrigin_FAULT_ERROR_ORIGIN_SYNTHETIC {
		t.Fatalf("the rule fabricated the error code, and the code that did so knows it: %v", fa)
	}
}

func TestFaultMechanism_aDisconnectIsTransportInterferenceAndReportsNoErrorOrigin(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("dropped", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, disconnect())}); err != nil {
		t.Fatal(err)
	}
	_ = produce(producer, "x")
	fa := firstFaultApplied(t, h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool { return ev.GetFaultApplied() != nil }))
	if fa.GetMechanism() != wire.FaultMechanism_FAULT_MECHANISM_TRANSPORT_INTERFERENCE || fa.Mechanism == nil {
		t.Fatalf("closing the connection is transport interference: %v", fa)
	}
	if fa.ErrorOrigin != nil {
		t.Fatalf("an error origin belongs to a response injection only; none was injected: %v", fa)
	}
}

func TestFaultMechanism_aTriggeredMutationIsABrokerStateMutationAndReportsNoErrorOrigin(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
		Rule: produceRule("moves", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, moveLeaderAction("t", 0, 1))}); err != nil {
		t.Fatal(err)
	}
	_ = produce(producer, "x")
	fa := firstFaultApplied(t, h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool { return ev.GetFaultApplied() != nil }))
	if fa.GetMechanism() != wire.FaultMechanism_FAULT_MECHANISM_BROKER_STATE_MUTATION || fa.Mechanism == nil {
		t.Fatalf("a leader move the backend runs is a broker state mutation: %v", fa)
	}
	if fa.ErrorOrigin != nil {
		t.Fatalf("a mutation fabricates no error answer, so it has no error origin: %v", fa)
	}
}
