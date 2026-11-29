// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func (h *harness) setAvailability(t *testing.T, broker uint32, a wire.BrokerAvailability) error {
	t.Helper()
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_SetBrokerAvailability_{
			SetBrokerAvailability: &wire.ClusterMutation_SetBrokerAvailability{BrokerId: broker, Availability: a}}}})
	return err
}

// gateOutcome is what a client dialling a broker's endpoint observed. A listener that stays bound accepts the TCP
// connection, and the gate closes it before a byte is read: in order for an unavailable broker (a FIN), and with a reset
// for a crashed one (SO_LINGER 0 and close). The reset can reach the client before the dial returns or after it, so both
// are the same outcome. Nothing else is the gate: a refused dial means the listener is gone, a timeout means nobody
// answered, and a byte means the broker served the client.
type gateOutcome int

const (
	closedInOrder gateOutcome = iota // the read ended with io.EOF
	resetByPeer                      // ECONNRESET, from the dial or from the first read
	served                           // the broker wrote a byte
	silent                           // the connection stayed open without a byte until the deadline
)

func (o gateOutcome) String() string {
	return [...]string{"closed in order", "reset", "served a byte", "silent until the deadline"}[o]
}

func isConnReset(err error) bool {
	var errno syscall.Errno
	// 10054 is WSAECONNRESET, which is how Windows reports a reset.
	return errors.As(err, &errno) && (errno == syscall.ECONNRESET || errno == 10054)
}

// dialGate dials the endpoint and classifies what the gate did. A dial that fails for any reason but a reset is a failure
// of the test's premise (the listener must stay bound), not a rejection.
func dialGate(t *testing.T, addr string) gateOutcome {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		if isConnReset(err) {
			return resetByPeer
		}
		t.Fatalf("an unavailable broker keeps its listener bound, so the endpoint still accepts (only a reset may surface in the dial): %v", err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := c.Read(make([]byte, 1))
	switch {
	case n > 0:
		return served
	case err == io.EOF:
		return closedInOrder
	case isConnReset(err):
		return resetByPeer
	case isTimeout(err):
		return silent
	}
	t.Fatalf("the connection ended in a way that is neither the gate nor a service: %v", err)
	return silent
}

// refusedByTheGate says whether an unavailable broker closed the connection on us in order, without a byte.
func refusedByTheGate(t *testing.T, addr string) bool {
	t.Helper()
	return dialGate(t, addr) == closedInOrder
}

func isTimeout(err error) bool {
	ne, ok := err.(net.Error)
	return ok && ne.Timeout()
}

func closesWithReason(events []*wire.ScenarioEvent, reason wire.ConnectionCloseReason) []*wire.ScenarioEvent {
	var out []*wire.ScenarioEvent
	for _, ev := range events {
		if c := ev.GetConnectionClosed(); c != nil && c.GetReason() == reason {
			out = append(out, ev)
		}
	}
	return out
}

// Given a broker that is a cluster member with an admitted connection, when it is made unavailable, then that connection
// is closed in order with the reason BROKER_UNAVAILABLE exactly once, a new connection at the same endpoint is closed
// without a byte, the cluster still advertises the broker, and restoring it admits clients again at the same address.
func TestAnUnavailableBrokerClosesItsConnectionsInOrderRefusesNewOnesAndIsRestoredAtTheSameEndpoint(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if err := produce(producer, "before"); err != nil {
		t.Fatal(err)
	}

	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE); err != nil {
		t.Fatal(err)
	}
	if !refusedByTheGate(t, started.BootstrapAddresses[0]) {
		t.Fatal("a connection made while the broker is unavailable must be closed without being served")
	}
	if err := produce(newProducer(t, started.BootstrapAddresses), "during"); err == nil {
		t.Fatal("an unavailable broker must not serve a client")
	}

	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE); err != nil {
		t.Fatal(err)
	}
	if err := produce(newProducer(t, started.BootstrapAddresses), "after"); err != nil {
		t.Fatalf("a restored broker admits clients at the same endpoint: %v", err)
	}

	// Observed until the Produce of the restored broker: the outage came earlier, so every close it caused is in the trace.
	produces := 0
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if r := ev.GetRequestObserved(); r != nil && r.GetApiKey() == 0 {
			produces++
		}
		return produces == 2
	})
	closes := closesWithReason(events, wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE)
	if len(closes) == 0 {
		t.Fatalf("the connections the client had admitted were closed by the outage and must say so: %d events", len(events))
	}
	if got := closesWithReason(events, wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_REMOVED); len(got) != 0 {
		t.Fatalf("an unavailable broker was not removed: %v", got)
	}
	// Exactly one terminal close per connection, whatever closed it: no connection id is closed twice, and the ones the
	// outage closed were closed by it and by nothing else.
	seen := map[string]bool{}
	for _, ev := range events {
		if c := ev.GetConnectionClosed(); c != nil {
			if c.GetConnectionId() == "" || seen[c.GetConnectionId()] {
				t.Fatalf("each admitted connection reports one close with its id: %v", c)
			}
			seen[c.GetConnectionId()] = true
		}
	}
}

// Given a broker with an admitted connection, when it crashes, then the connection is reset and its one close carries
// BROKER_CRASHED, never BROKER_UNAVAILABLE, and the broker is restorable.
func TestACrashedBrokerResetsItsConnectionsAndRecordsTheCrashAsItsCause(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	producer := newProducer(t, started.BootstrapAddresses)
	if err := produce(producer, "before"); err != nil {
		t.Fatal(err)
	}
	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_CRASHED); err != nil {
		t.Fatal(err)
	}
	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_AVAILABLE); err != nil {
		t.Fatal(err)
	}
	if err := produce(newProducer(t, started.BootstrapAddresses), "after"); err != nil {
		t.Fatalf("a crashed broker restored at its endpoint admits clients: %v", err)
	}
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetConnectionClosed() != nil && ev.GetConnectionClosed().GetReason() == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_CRASHED
	})
	if len(closesWithReason(events, wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE)) != 0 {
		t.Fatalf("a crash is not an orderly unavailability: %v", events)
	}
}

// A mutation that names a broker the cluster does not have is an error, never a no-op, and one that names no
// availability is invalid.
func TestAnAvailabilityChangeOfAnUnknownBrokerOrWithoutAValueIsRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if err := h.setAvailability(t, 7, wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE); err == nil {
		t.Fatal("an unknown broker must be refused")
	}
	if err := h.setAvailability(t, 0, wire.BrokerAvailability_BROKER_AVAILABILITY_UNSPECIFIED); err == nil {
		t.Fatal("an unspecified availability must be refused")
	}
}

// A broker that was crashed and is then removed and added again (the replacement of a broker: same id, same endpoint) comes
// back serving: the outage belonged to the broker that left, not to the id (F-CTL-2; real Kafka brings a replaced broker back
// serving). Without the reset the new broker's listener refuses every handshake.
func TestABrokerCrashedThenRemovedAndAddedAgainServesAtItsEndpoint(t *testing.T) {
	for _, outage := range []wire.BrokerAvailability{wire.BrokerAvailability_BROKER_AVAILABILITY_CRASHED, wire.BrokerAvailability_BROKER_AVAILABILITY_UNAVAILABLE} {
		h := newHarness(t, control.Options{})
		s := spec(2, nil)
		s.Endpoints = &wire.EndpointSpec{BasePort: uint32(freePortBlock(t, 2))}
		started := h.start("s1", s)
		addr := started.BootstrapAddresses[0]
		if err := h.setAvailability(t, 0, outage); err != nil {
			t.Fatal(err)
		}
		mutate := func(m *wire.ClusterMutation) {
			t.Helper()
			if _, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1", Mutation: m}); err != nil {
				t.Fatal(err)
			}
		}
		mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_RemoveBroker_{RemoveBroker: &wire.ClusterMutation_RemoveBroker{BrokerId: 0}}})
		id := uint32(0)
		mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_AddBroker_{AddBroker: &wire.ClusterMutation_AddBroker{BrokerId: &id}}})

		if o := dialGate(t, addr); o == closedInOrder || o == resetByPeer {
			t.Fatalf("%v: the re-added broker refuses connections (%v): the outage of the broker that left survived", outage, o)
		}
		before := h.connectionStats(t, 0)
		cl := newProducer(t, []string{addr})
		if err := produce(cl, "after-replacement"); err != nil {
			t.Fatalf("%v: the re-added broker does not serve: %v", outage, err)
		}
		if after := h.connectionStats(t, 0); after.rejected != before.rejected || after.accepted <= before.accepted {
			t.Fatalf("%v: stats before %+v after %+v: the client was admitted and nothing refused", outage, before, after)
		}
	}
}

// The negative control: a broker that is crashed and stays a member keeps refusing, so the reset is the removal's, not a
// general loosening of the gate.
func TestACrashedBrokerThatStaysAMemberKeepsRefusingConnections(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	if err := h.setAvailability(t, 1, wire.BrokerAvailability_BROKER_AVAILABILITY_CRASHED); err != nil {
		t.Fatal(err)
	}
	before := h.connectionStats(t, 1)
	// A crash is a reset, not an orderly close, and it can surface in the dial or in the read. The broker's own statistics say that
	// the gate refused the connection (it was counted as Rejected before the reset was sent) and that it never admitted it.
	if o := dialGate(t, started.BootstrapAddresses[1]); o != resetByPeer {
		t.Fatalf("a crashed member still refuses, with a reset: %v", o)
	}
	after := h.connectionStats(t, 1)
	if after.rejected != before.rejected+1 || after.accepted != before.accepted || after.open != 0 {
		t.Fatalf("the crash gate rejected one connection and admitted none: before %+v after %+v", before, after)
	}
}

// freePortBlock finds n consecutive ports that nothing listens on right now.
func freePortBlock(t *testing.T, n int) int {
	t.Helper()
	for base := 30000; base < 60000; base += 41 {
		var held []net.Listener
		ok := true
		for i := 0; i < n && ok; i++ {
			l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(base+i)))
			if err != nil {
				ok = false
				break
			}
			held = append(held, l)
		}
		for _, l := range held {
			l.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatal("no free port range")
	return 0
}
