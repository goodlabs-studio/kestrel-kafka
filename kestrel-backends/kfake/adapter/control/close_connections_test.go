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

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func (h *harness) closeBrokerConnections(broker uint32) error {
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_CloseBrokerConnections_{
			CloseBrokerConnections: &wire.ClusterMutation_CloseBrokerConnections{BrokerId: broker}}}})
	return err
}

// servesApiVersions says whether a connection still gets a complete ApiVersions answer.
func servesApiVersions(c net.Conn) bool {
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.Write([]byte{0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 7, 0xff, 0xff}); err != nil {
		return false
	}
	head := make([]byte, 4)
	for n := 0; n < 4; {
		m, err := c.Read(head[n:])
		if err != nil {
			return false
		}
		n += m
	}
	size := int(head[0])<<24 | int(head[1])<<16 | int(head[2])<<8 | int(head[3])
	for n := 0; n < size; {
		m, err := c.Read(make([]byte, size-n))
		if err != nil {
			return false
		}
		n += m
	}
	return true
}

// Given two connections a broker admitted, when its connections are closed through the control protocol, then both end, a
// connection dialled right after is served at the same endpoint, each closed connection reports one close with the reason
// CONNECTIONS_CLOSED (never BROKER_UNAVAILABLE), the stats show Open down by two, Accepted counting on and nothing Rejected.
func TestClosingABrokersConnectionsThroughTheControlProtocolKeepsItAvailable(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	first, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if !servesApiVersions(first) || !servesApiVersions(second) {
		t.Fatal("a broker serves the connections it admitted")
	}
	before := h.connectionStats(t, 0)

	if err := h.closeBrokerConnections(0); err != nil {
		t.Fatal(err)
	}

	if servesApiVersions(first) || servesApiVersions(second) {
		t.Fatal("the connections the broker had admitted end")
	}
	fresh, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if !servesApiVersions(fresh) {
		t.Fatal("the broker is still available: a connection dialled right after is served")
	}
	after := h.connectionStats(t, 0)
	if after.open != before.open-2+1 || after.rejected != before.rejected || after.accepted != before.accepted+1 {
		t.Fatalf("Open drops by the closed ones, Accepted counts on, nothing is Rejected: before %+v, after %+v", before, after)
	}

	closed := 0
	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		if c := ev.GetConnectionClosed(); c != nil && c.GetReason() == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_CONNECTIONS_CLOSED {
			closed++
		}
		return closed == 2
	})
	if got := closesWithReason(events, wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_BROKER_UNAVAILABLE); len(got) != 0 {
		t.Fatalf("closing connections is not an outage: %v", got)
	}
	seen := map[string]bool{}
	for _, ev := range events {
		if c := ev.GetConnectionClosed(); c != nil {
			if c.GetConnectionId() == "" || seen[c.GetConnectionId()] {
				t.Fatalf("each connection reports one close with its id: %v", c)
			}
			seen[c.GetConnectionId()] = true
		}
	}
}

// A mutation that names a broker the cluster does not have is an error, never a no-op, and changes nothing.
func TestClosingTheConnectionsOfAnUnknownBrokerThroughTheControlProtocolIsRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	conn, err := net.DialTimeout("tcp", started.BootstrapAddresses[0], 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !servesApiVersions(conn) {
		t.Fatal("a broker serves the connection it admitted")
	}
	if err := h.closeBrokerConnections(7); err == nil {
		t.Fatal("an unknown broker must be refused")
	}
	if !servesApiVersions(conn) {
		t.Fatal("a refused mutation closed a connection")
	}
}
