// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Accept-then-silence leaves evidence: the stall is recorded as ConnectionStalled, naming the rule and the connection, caused by the
// rule's RuleArmed, once per stalled connection, and a connection the rule did not stall has none.
func TestAStalledConnectionIsRecordedAsStalledCausedByTheArmingOfItsRule(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	tl := h.follow("s1")
	if err := h.armStall("s1", "stop", 1, u64(0), nil, uint32(stallBound.Milliseconds())); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, addr)
	rc.send(apiVersionsFrame())
	isStalled := func(ev *wire.ScenarioEvent) bool { return ev.GetConnectionStalled() != nil }
	stalled := tl.await("the stall", isStalled)
	// the rule acted once: a second connection is served and is not recorded as stalled
	if ok, err := answered(t, addr); !ok {
		t.Fatalf("a spent stall rule stalls nothing: %v", err)
	}
	events := tl.snapshot()
	if n := count(events, isStalled); n != 1 {
		t.Fatalf("exactly the connection the rule stalled, got %d: %v", n, summary(events))
	}
	s := stalled.GetConnectionStalled()
	if s.GetRuleId() != "stop" || s.GetConnectionId() == "" {
		t.Fatalf("the stall names its rule and its connection: %v", stalled)
	}
	var armed *wire.ScenarioEvent
	for _, ev := range events {
		if ev.GetRuleArmed() != nil && ev.GetRuleArmed().RuleId == "stop" {
			armed = ev
		}
	}
	if armed == nil || causeOf(t, events, stalled).EventId != armed.EventId {
		t.Fatalf("a stall is caused by the arming of its rule: %v", stalled)
	}
}
