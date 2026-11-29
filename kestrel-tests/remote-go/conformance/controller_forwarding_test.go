// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func controllerForwardingStep(enabled *bool) *remotev1.MutateStep {
	return &remotev1.MutateStep{Mutation: &remotev1.MutateStep_SetControllerForwarding{
		SetControllerForwarding: &remotev1.SetControllerForwardingMutation{Enabled: enabled}}}
}

func createTopicErrorAt(t *testing.T, addr, topic string) int16 {
	t.Helper()
	req := kmsg.NewPtrCreateTopicsRequest()
	req.SetVersion(4)
	req.TimeoutMillis = 5000
	ct := kmsg.NewCreateTopicsRequestTopic()
	ct.Topic, ct.NumPartitions, ct.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, ct)
	resp := kmsg.NewPtrCreateTopicsResponse()
	resp.SetVersion(4)
	if err := resp.ReadFrom(rawAnswer(t, addr, req, 4)); err != nil {
		t.Fatal(err)
	}
	return resp.Topics[0].ErrorCode
}

// C163: controller forwarding is switched on and off through a mutation whose switch must be stated (not set is not off),
// and against the real sidecar a controller request sent to a broker that is not the controller answers NOT_CONTROLLER while it is off,
// is executed by the controller while it is on, and the delegation is one event of the trace, naming the request, the API, the broker
// that received it and the controller (cluster.mutation.set-controller-forwarding.v1).
func TestC163_controllerForwardingIsSwitchedByAMutationAndADelegatedRequestIsAnEventOfTheTrace(t *testing.T) {
	f := newFixture(t)
	req := createRequest("k1", f.sess)
	req.Specification.Brokers = 3
	op, err := f.clients.sessions.CreateSession(f.h.principal(), req)
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED {
		t.Fatalf("the cluster did not open: %v %v", op, err)
	}
	opened := op.GetCreateSession().GetOpened()
	id := opened.GetSessionId()
	addrs := opened.GetBootstrapServers()

	_, err = f.mutateRaw(id, "bad", controllerForwardingStep(nil))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)
	f.assertNoRecord(t, id, "bad")

	if got := createTopicErrorAt(t, addrs[0], "before"); got != 41 {
		t.Fatalf("with forwarding off a broker that is not the controller answers NOT_CONTROLLER: %d", got)
	}
	on, off := true, false
	if first := f.mutate(t, id, "on", controllerForwardingStep(&on)); first.GetExecuteMutation().GetKind() != "set-controller-forwarding" {
		t.Fatalf("the mutation is the switch: %v", first)
	}
	if got := createTopicErrorAt(t, addrs[0], "forwarded"); got != 0 {
		t.Fatalf("the controller's answer reaches the client of the other broker: %d", got)
	}
	f.mutate(t, id, "off", controllerForwardingStep(&off))
	if got := createTopicErrorAt(t, addrs[0], "after"); got != 41 {
		t.Fatalf("with forwarding off again the other broker answers NOT_CONTROLLER: %d", got)
	}

	finished := f.finish(t, id, "f")
	var delegations int
	for _, ev := range eventsOf(t, finished) {
		if d := ev.GetControllerRequestDelegated(); d != nil {
			delegations++
			if d.GetApiKey() != 19 || d.GetFromBroker() != 0 || d.GetToBroker() != 2 || d.GetRequestId() == "" {
				t.Fatalf("the event names the request, the API, the receiving broker and the controller: %v", d)
			}
		}
	}
	if delegations != 1 {
		t.Fatalf("one delegation ran and one is an event of the trace: %d", delegations)
	}
}
