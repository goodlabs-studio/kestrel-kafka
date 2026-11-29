// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// ask writes one flexible request to the broker at addr on a connection of its own and returns its answer.
func ask(t *testing.T, addr string, req kmsg.Request) kmsg.Response {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	resp, err := exchange(conn, req, 7)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func controllerReportedBy(t *testing.T, addr string) int32 {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(9)
	return ask(t, addr, req).(*kmsg.MetadataResponse).ControllerID
}

// createTopicErrorAt is the error the broker at addr answers one CreateTopics with: only the controller creates a topic.
func createTopicErrorAt(t *testing.T, addr, topic string) int16 {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(5)
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	return ask(t, addr, req).(*kmsg.CreateTopicsResponse).Topics[0].ErrorCode
}

// Given three brokers, when the backend chooses another controller, then every broker reports it, it alone creates a topic, the
// others answer NOT_CONTROLLER, a broker the cluster does not have changes nothing, and the old controller can then be removed
// while the new one cannot.
func TestChoosingTheControllerIsNativeEveryBrokerReportsItAndItAloneServesControllerRequests(t *testing.T) {
	c, err := Start(Spec{Brokers: 3, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	addrs := c.Addrs()
	before := c.Controller()
	target := (before + 1) % 3

	if got := createTopicErrorAt(t, addrs[target], "before-switch"); got != 41 {
		t.Fatalf("a broker that is not the controller answers NOT_CONTROLLER: %d", got)
	}
	if err := c.SetController(target); err != nil {
		t.Fatal(err)
	}
	for i, addr := range addrs {
		if got := controllerReportedBy(t, addr); got != target {
			t.Fatalf("broker %d reports the chosen controller: %d, not %d", i, got, target)
		}
	}
	if got := createTopicErrorAt(t, addrs[target], "after-switch"); got != 0 {
		t.Fatalf("the chosen controller creates the topic: %d", got)
	}
	if got := createTopicErrorAt(t, addrs[before], "refused-by-the-old"); got != 41 {
		t.Fatalf("the former controller now answers NOT_CONTROLLER: %d", got)
	}

	if err := c.SetController(9); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a broker the cluster does not have is not found: %v", err)
	}
	if got := controllerReportedBy(t, addrs[0]); got != target {
		t.Fatalf("a refused selection changed nothing: %d", got)
	}
	if err := c.RemoveBroker(before); err != nil {
		t.Fatalf("the former controller can be removed: %v", err)
	}
	if got := c.Controller(); got != target {
		t.Fatalf("removing a broker that is not the controller moves nothing: %d", got)
	}
}
