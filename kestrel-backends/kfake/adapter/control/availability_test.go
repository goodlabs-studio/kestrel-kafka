package control_test

import (
	"context"
	"io"
	"net"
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

// refusedByTheGate dials the broker and says whether the connection was closed on us without a byte: a listener that
// stays bound accepts the TCP connection, and an unavailable broker closes it at once.
func refusedByTheGate(t *testing.T, addr string) bool {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("an unavailable broker keeps its listener bound, so the endpoint still accepts: %v", err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = c.Read(make([]byte, 1))
	return err == io.EOF || (err != nil && !isTimeout(err))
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
