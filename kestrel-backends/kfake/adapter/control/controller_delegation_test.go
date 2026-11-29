// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func createTopicAt(t *testing.T, addr, topic string) int16 {
	t.Helper()
	return createTopicVia(t, func(req kmsg.Request, version int16) []byte { return rawExchange(t, addr, req, version) }, topic)
}

// createTopicAt is createTopicAt on the harness's network.
func (h *harness) createTopicAt(addr, topic string) int16 {
	h.t.Helper()
	return createTopicVia(h.t, func(req kmsg.Request, version int16) []byte { return h.rawExchange(addr, req, version) }, topic)
}

func createTopicVia(t *testing.T, exchange func(kmsg.Request, int16) []byte, topic string) int16 {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(4) // a version the raw header can carry; the delegated copy is sent at a flexible one
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	resp := kmsg.NewPtrCreateTopicsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(exchange(req, 4)); err != nil {
		t.Fatal(err)
	}
	return resp.Topics[0].ErrorCode
}

func setControllerForwarding(t *testing.T, h *harness, on bool) {
	t.Helper()
	if err := h.mutate(&wire.ClusterMutation{Mutation: &wire.ClusterMutation_SetControllerForwarding_{
		SetControllerForwarding: &wire.ClusterMutation_SetControllerForwarding{Enabled: on}}}); err != nil {
		t.Fatal(err)
	}
}

// A controller request sent to a broker that is not the controller is delegated while delegation is on, and the delegation is an
// event of its own: caused by the client's request, naming the broker that received it and the controller that executed it, recorded
// once, and the backend's own copy of the request is not in the trace as the system under test's.
func TestADelegatedControllerRequestIsRecordedOnceCausedByTheClientsRequest(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(3, nil))
	tl := h.follow("s1")
	addrs := started.BootstrapAddresses

	// kfake's controller is the last broker; broker 0 is not it.
	if got := createTopicAt(t, addrs[0], "refused"); got != 41 {
		t.Fatalf("with delegation off the broker answers NOT_CONTROLLER: %d", got)
	}
	setControllerForwarding(t, h, true)
	if got := createTopicAt(t, addrs[0], "forwarded"); got != 0 {
		t.Fatalf("the controller's answer reaches the client: %d", got)
	}
	delegated := tl.await("the delegation", func(ev *wire.ScenarioEvent) bool { return ev.GetControllerRequestDelegated() != nil })
	d := delegated.GetControllerRequestDelegated()
	if d.GetApiKey() != 19 || d.GetFromBroker() != 0 || d.GetToBroker() != 2 {
		t.Fatalf("the event names the API, the receiving broker and the controller: %v", delegated)
	}
	var observed *wire.ScenarioEvent
	for _, ev := range tl.snapshot() {
		if r := ev.GetRequestObserved(); r != nil && ev.GetEventId() == delegated.GetCausedBy() {
			observed = ev
		}
	}
	if observed == nil || observed.GetRequestObserved().GetRequestId() != d.GetRequestId() || observed.GetRequestObserved().GetApiKey() != 19 {
		t.Fatalf("the delegation is caused by the RequestObserved of the client's CreateTopics: %v", delegated)
	}
	if n := count(tl.snapshot(), func(ev *wire.ScenarioEvent) bool {
		return ev.GetRequestObserved() != nil && ev.GetRequestObserved().GetApiKey() == 19
	}); n != 2 {
		t.Fatalf("only the client's two CreateTopics are the system under test's (the delegated copy is the backend's): %d", n)
	}
	if n := count(tl.snapshot(), func(ev *wire.ScenarioEvent) bool { return ev.GetControllerRequestDelegated() != nil }); n != 1 {
		t.Fatalf("one delegation ran and one is recorded: %d", n)
	}
	if got := createTopicAt(t, addrs[2], "native"); got != 0 {
		t.Fatalf("the controller serves its own request: %d", got)
	}
	if n := count(tl.snapshot(), func(ev *wire.ScenarioEvent) bool { return ev.GetControllerRequestDelegated() != nil }); n != 1 {
		t.Fatalf("a request the controller served itself is not a delegation: %d", n)
	}
}
