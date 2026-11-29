// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"fmt"
	"sync"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func createTopicErrorAtVersion(t *testing.T, addr, topic string, version int16) int16 {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(version)
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	resp := ask(t, addr, req).(*kmsg.CreateTopicsResponse)
	if len(resp.Topics) == 0 {
		t.Fatalf("the answer names no topic: %+v", resp)
	}
	return resp.Topics[0].ErrorCode
}

// F-CTRL-1 (ORKA, 2026-11-25): a delegation is a request of the backend's own, so it reaches the controller by the address the broker is
// bound to and never by the one the cluster advertises. With an advertised host that is not the bind host, a controller request sent to
// another broker is still executed by the controller and answered, and the delegation is still reported.
func TestADelegationReachesTheControllerWhateverHostTheClusterAdvertises(t *testing.T) {
	c := start(t, 2, Endpoints{BindHost: "127.0.0.1", AdvertisedHost: "localhost"})
	var mu sync.Mutex
	var reports []DelegationReport
	c.InstallControllerDelegation(func() string { return "request-under-test" }, func(d DelegationReport) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, d)
	})
	c.SetControllerForwarding(true)
	addrs := c.Addrs()
	controller := c.Controller()
	other := (controller + 1) % 2
	for _, version := range []int16{5, 7} { // flexible versions: the helper frames a flexible header; below the first flexible one the control test covers it
		if got := createTopicErrorAtVersion(t, addrs[other], fmt.Sprintf("advertised-v%d", version), version); got != 0 {
			t.Fatalf("v%d: the controller executed the request although the cluster advertises another host: %d", version, got)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 2 || reports[0].From != other || reports[0].To != controller {
		t.Fatalf("each delegation is reported with the receiving broker and the controller: %+v", reports)
	}
}

func deleteTopicErrorAt(t *testing.T, addr, topic string) int16 {
	t.Helper()
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.SetVersion(6)
	req.TimeoutMillis = 5000
	dt := kmsg.NewDeleteTopicsRequestTopic()
	name := topic
	dt.Topic = &name
	req.Topics = append(req.Topics, dt)
	return ask(t, addr, req).(*kmsg.DeleteTopicsResponse).Topics[0].ErrorCode
}

// Given a cluster whose controller is one broker, when delegation is on, then a controller request sent to another broker is
// executed by the controller and answered with its answer (the topic exists), the delegation is reported once with the receiving
// broker and the controller, a request sent to the controller itself is not reported, and with delegation off the other broker
// answers NOT_CONTROLLER again. The delegated copy is the backend's own request: nothing of it is the system under test's.
func TestAControllerRequestToAnotherBrokerIsDelegatedToTheControllerWhileDelegationIsOn(t *testing.T) {
	c, err := Start(Spec{Brokers: 3, Major: 3, Minor: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var mu sync.Mutex
	var reports []DelegationReport
	c.InstallControllerDelegation(func() string { return "request-under-test" }, func(d DelegationReport) {
		mu.Lock()
		defer mu.Unlock()
		reports = append(reports, d)
	})
	addrs := c.Addrs()
	controller := c.Controller()
	other := (controller + 1) % 3

	if got := createTopicErrorAt(t, addrs[other], "off"); got != 41 {
		t.Fatalf("with delegation off a broker that is not the controller answers NOT_CONTROLLER: %d", got)
	}
	c.SetControllerForwarding(true)
	if got := createTopicErrorAt(t, addrs[other], "delegated"); got != 0 {
		t.Fatalf("the controller's answer reaches the client of the other broker: %d", got)
	}
	if got := createTopicErrorAt(t, addrs[controller], "delegated"); got != 36 {
		t.Fatalf("the topic the controller created for the other broker exists (TOPIC_ALREADY_EXISTS): %d", got)
	}
	if got := deleteTopicErrorAt(t, addrs[other], "delegated"); got != 0 {
		t.Fatalf("a DeleteTopics is delegated too: %d", got)
	}
	if got := createTopicErrorAt(t, addrs[controller], "direct"); got != 0 {
		t.Fatalf("the controller serves its own request natively: %d", got)
	}
	mu.Lock()
	n := len(reports)
	first := reports[0]
	mu.Unlock()
	if n != 2 {
		t.Fatalf("two delegations ran (CreateTopics and DeleteTopics) and the native one is not reported: %d", n)
	}
	if first.Request != "request-under-test" || first.API != 19 || first.From != other || first.To != controller {
		t.Fatalf("the report names the request, the API, the receiving broker and the controller: %+v", first)
	}

	c.SetControllerForwarding(false)
	if got := createTopicErrorAt(t, addrs[other], "off-again"); got != 41 {
		t.Fatalf("with delegation off again the other broker answers NOT_CONTROLLER: %d", got)
	}
	// Choosing another controller moves where requests are delegated to.
	if err := c.SetController(other); err != nil {
		t.Fatal(err)
	}
	c.SetControllerForwarding(true)
	if got := createTopicErrorAt(t, addrs[controller], "moved"); got != 0 {
		t.Fatalf("the former controller now delegates to the new one: %d", got)
	}
	mu.Lock()
	last := reports[len(reports)-1]
	mu.Unlock()
	if last.From != controller || last.To != other {
		t.Fatalf("the delegation follows the controller: %+v", last)
	}
}
