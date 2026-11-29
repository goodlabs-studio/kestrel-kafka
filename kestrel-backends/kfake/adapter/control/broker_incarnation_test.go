// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// A broker id's incarnation (ADR-0014 amendment): a removal ends it (its connections are closed and recorded as BROKER_REMOVED, its
// outage goes with it, and, if it was the native controller, the lowest surviving id becomes the controller and the move is
// recorded); an add begins a new one, on the endpoint its id maps to or, when asked, on a new one.

func removeBroker(t *testing.T, h *harness, id uint32) error {
	t.Helper()
	return h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: id}}})
}

func addBroker(t *testing.T, h *harness, id uint32, newEndpoint bool) error {
	t.Helper()
	return h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{AddBroker: &wire.ClusterMutation_AddBroker{BrokerId: &id, NewEndpoint: newEndpoint}}})
}

func isControllerMoved(ev *wire.ScenarioEvent) bool { return ev.GetControllerMoved() != nil }

func brokerAddress(t *testing.T, via string, id int32) string {
	t.Helper()
	for _, b := range metadataOf(t, via).Brokers {
		if b.NodeID == id {
			return kmsgAddr(b)
		}
	}
	t.Fatalf("Metadata lists no broker %d", id)
	return ""
}

func kmsgAddr(b kmsg.MetadataResponseBroker) string {
	return b.Host + ":" + itoa(int(b.Port))
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	s := ""
	for ; n > 0; n /= 10 {
		s = string(rune('0'+n%10)) + s
	}
	return s
}

// Given the native controller (the last broker), when it is removed, then the lowest surviving broker is the controller everywhere a
// client reads it, the controller serves controller requests itself, the move is recorded once and names both brokers, and the
// connections of the removed broker closed with BROKER_REMOVED. It runs over real TCP and, with the absence of a second move
// asserted over a trace delivered through the end of the stimulus, over the virtual network.
func TestRemovingTheNativeControllerMovesItToTheLowestSurvivingBrokerAndRecordsIt(t *testing.T) {
	onBothTransports(t, func(t *testing.T, h *harness, mkSpec func(uint32) *wire.ClusterSpec) {
		started := h.start("s1", mkSpec(3))
		tl := h.follow("s1")
		addrs := started.BootstrapAddresses
		if got := h.metadataOf(addrs[0]).ControllerID; got != 2 {
			t.Fatalf("premise: the controller is the last broker: %d", got)
		}
		cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(addrs[2]), kgo.RequestRetries(0)}, h.kgoOpts()...)...)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		if _, err := kmsg.NewPtrApiVersionsRequest().RequestWith(context.Background(), cl); err != nil {
			t.Fatal(err)
		}

		if err := removeBroker(t, h, 2); err != nil {
			t.Fatalf("the controller can be removed: %v", err)
		}
		for _, via := range addrs[:2] {
			md := h.metadataOf(via)
			if md.ControllerID != 0 || len(md.Brokers) != 2 {
				t.Fatalf("via %s: controller %d with %d brokers, want 0 with 2", via, md.ControllerID, len(md.Brokers))
			}
		}
		moved := tl.await("the controller move", isControllerMoved).GetControllerMoved()
		if moved.GetFromBroker() != 2 || moved.GetToBroker() != 0 {
			t.Fatalf("the event names the broker that left and the one chosen: %v", moved)
		}
		tl.await("the removed broker's connection closing", func(ev *wire.ScenarioEvent) bool {
			return ev.GetConnectionClosed().GetReason() == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED
		})
		if got := h.createTopicAt(addrs[0], "after-move"); got != 0 {
			t.Fatalf("the new controller serves controller requests itself: %d", got)
		}
		if got := h.createTopicAt(addrs[1], "refused-at-ordinary"); got != 41 {
			t.Fatalf("a broker that is not the controller answers NOT_CONTROLLER: %d", got)
		}
		// The move is recorded by the mutation, which has returned; every event recorded since is delivered before the count.
		h.delivered(tl, "s1")
		if n := count(tl.snapshot(), isControllerMoved); n != 1 {
			t.Fatalf("one move, one event: %d", n)
		}
	})
}

// The negative controls: removing a broker that is not the controller moves nothing and records nothing, and the last broker, which
// has no successor, is still refused.
func TestRemovingAnOrdinaryBrokerMovesNoControllerAndTheLastBrokerCannotBeRemoved(t *testing.T) {
	onBothTransports(t, func(t *testing.T, h *harness, mkSpec func(uint32) *wire.ClusterSpec) {
		started := h.start("s1", mkSpec(2))
		tl := h.follow("s1")
		if err := removeBroker(t, h, 0); err != nil {
			t.Fatal(err)
		}
		if got := h.metadataOf(started.BootstrapAddresses[1]).ControllerID; got != 1 {
			t.Fatalf("the controller stayed: %d", got)
		}
		if err := removeBroker(t, h, 1); err == nil {
			t.Fatal("the last broker cannot be removed")
		}
		// Both mutations have returned: whatever they record is recorded, and the tail has everything recorded through here.
		h.delivered(tl, "s1")
		if n := count(tl.snapshot(), isControllerMoved); n != 0 {
			t.Fatalf("nothing moved, nothing is recorded: %d", n)
		}
	})
}

// Given a broker added again under the id of one that was removed, when the add asks for a new endpoint, then the broker listens on
// another port and serves there, and the old endpoint no longer answers; without the request it comes back at the endpoint its id maps to.
func TestABrokerAddedAgainOnANewEndpointIsAnotherAddressAndServes(t *testing.T) {
	for _, fresh := range []bool{true, false} {
		h := newHarness(t, control.Options{})
		s := spec(2, nil)
		s.Endpoints = &wire.EndpointSpec{BasePort: uint32(freePortBlock(t, 2))}
		started := h.start("s1", s)
		via := started.BootstrapAddresses[1]
		old := brokerAddress(t, via, 0)
		if err := removeBroker(t, h, 0); err != nil {
			t.Fatal(err)
		}
		if err := addBroker(t, h, 0, fresh); err != nil {
			t.Fatal(err)
		}
		now := brokerAddress(t, via, 0)
		if fresh == (now == old) {
			t.Fatalf("new endpoint %v: the broker was at %s and is at %s", fresh, old, now)
		}
		if err := produce(newProducer(t, []string{now}), "reincarnated"); err != nil {
			t.Fatalf("new endpoint %v: the broker serves at %s: %v", fresh, now, err)
		}
		if fresh && answersAtAll(old) {
			t.Fatalf("the old endpoint %s still answers", old)
		}
	}
}

// answersAtAll says whether something accepts a connection at addr.
func answersAtAll(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}
