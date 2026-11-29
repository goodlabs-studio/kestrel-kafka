// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A connection rule scoped to one broker, and a stop-reading that also acts on the connections that broker already has open (ORKA Q-10,
// StallNodeReads): the broker stops draining its sockets, so what its peers send is accepted by the kernel and never processed, while
// the other brokers serve; releasing it completes every pending request once.

func (h *harness) armStopReading(rule string, broker *int32, includeOpen bool, boundMillis uint32) error {
	h.t.Helper()
	_, err := h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{SessionId: "s1",
		Rule: &wire.ConnectionRule{RuleId: rule, Count: 1000, BrokerId: broker, IncludeOpen: includeOpen,
			Action: &wire.ConnectionRule_Stall_{Stall: &wire.ConnectionRule_Stall{InputAfterBytes: u64(0), ReleaseAfterMillis: boundMillis}}}})
	return err
}

func TestAConnectionRuleScopedToABrokerActsOnThatBrokersNewConnectionsOnly(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	one := int32(1)
	if err := h.armStopReading("scoped", &one, false, 20000); err != nil {
		t.Fatal(err)
	}
	other := dialRaw(t, started.BootstrapAddresses[0])
	other.send(apiVersionsFrame())
	if got, _ := readFor(other.conn, holdSettle, full); len(got) != full {
		t.Fatalf("broker 0 is not the scoped broker and serves: %d of %d bytes", len(got), full)
	}
	scoped := dialRaw(t, started.BootstrapAddresses[1])
	scoped.send(apiVersionsFrame())
	if got, ended := readFor(scoped.conn, 600*time.Millisecond, full); len(got) != 0 || ended {
		t.Fatalf("broker 1 stopped reading: %d bytes, ended=%v", len(got), ended)
	}
}

func TestStopReadingThatIncludesOpenConnectionsHoldsOnlyTheScopedBrokersAndIsReleasedByDisarming(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	tl := h.follow("s1")
	zero := int32(0)
	stalled := dialRaw(t, started.BootstrapAddresses[0])
	healthy := dialRaw(t, started.BootstrapAddresses[1])
	for _, rc := range []*rawClient{stalled, healthy} {
		rc.send(apiVersionsFrame())
		if got, _ := readFor(rc.conn, holdSettle, full); len(got) != full {
			t.Fatalf("premise: both open connections are served: %d", len(got))
		}
	}

	if err := h.armStopReading("deaf", &zero, true, 30000); err != nil {
		t.Fatal(err)
	}
	ev := tl.await("the open connection stalled", func(ev *wire.ScenarioEvent) bool { return ev.GetConnectionStalled() != nil })
	if ev.GetConnectionStalled().GetRuleId() != "deaf" || ev.GetConnectionStalled().GetConnectionId() == "" {
		t.Fatalf("the witness names the rule and the connection: %v", ev)
	}
	before := count(tl.snapshot(), isRequest)
	stalled.send(apiVersionsFrame())
	healthy.send(apiVersionsFrame())
	if got, _ := readFor(healthy.conn, holdSettle, full); len(got) != full {
		t.Fatalf("the other broker's open connection is served: %d", len(got))
	}
	if got, ended := readFor(stalled.conn, 600*time.Millisecond, full); len(got) != 0 || ended {
		t.Fatalf("the open connection of the scoped broker is deaf: %d bytes, ended=%v", len(got), ended)
	}
	if n := count(tl.snapshot(), isRequest); n != before+1 {
		t.Fatalf("only the healthy request was read: %d new requests", n-before)
	}
	if n := count(tl.snapshot(), func(ev *wire.ScenarioEvent) bool { return ev.GetConnectionStalled() != nil }); n != 1 {
		t.Fatalf("only the scoped broker's connection is a stalled one: %d", n)
	}

	released := time.Now()
	if _, err := h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "deaf"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := readFor(stalled.conn, 5*time.Second, full); len(got) != full {
		t.Fatalf("disarming releases what the rule held back: %d of %d bytes", len(got), full)
	}
	if time.Since(released) > 5*time.Second {
		t.Fatal("the release was not prompt")
	}
}

// The negative controls: an open connection is untouched without include_open, and include_open is refused for a stall that has a
// boundary counted from accept.
func TestAnOpenConnectionIsNotStalledUnlessTheRuleAsksAndTheAskIsRefusedWhereItHasNoMeaning(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	open := dialRaw(t, started.BootstrapAddresses[0])
	open.send(apiVersionsFrame())
	readFor(open.conn, holdSettle, full)
	if err := h.armStopReading("future", nil, false, 20000); err != nil {
		t.Fatal(err)
	}
	open.send(apiVersionsFrame())
	if got, _ := readFor(open.conn, holdSettle, full); len(got) != full {
		t.Fatalf("a rule that does not include open connections leaves them alone: %d", len(got))
	}
	_, err := h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{SessionId: "s1",
		Rule: &wire.ConnectionRule{RuleId: "out", Count: 1, IncludeOpen: true,
			Action: &wire.ConnectionRule_Stall_{Stall: &wire.ConnectionRule_Stall{OutputAfterBytes: u64(0), ReleaseAfterMillis: 1000}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("include_open on a stall of output: %v, want InvalidArgument", err)
	}
	_, err = h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{SessionId: "s1",
		Rule: &wire.ConnectionRule{RuleId: "refuse", Count: 1, IncludeOpen: true, Action: &wire.ConnectionRule_Refuse_{Refuse: &wire.ConnectionRule_Refuse{}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("include_open on a refusal: %v, want InvalidArgument", err)
	}
	if err := h.armStopReading("unknown", func() *int32 { v := int32(9); return &v }(), false, 1000); status.Code(err) != codes.NotFound {
		t.Fatalf("a rule scoped to a broker that is not in the cluster: %v, want NotFound", err)
	}
}
