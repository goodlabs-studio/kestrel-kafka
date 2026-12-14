// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	bs "github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

func probeCall(api, version int32, route remotev1.ProbeRoute, tag uint32) *bs.Call {
	pair := &remotev1.ActorProtocolProbePair{Actor: "probe", Api: proto.Int32(api), Version: proto.Int32(version), Route: route, PlainTopic: "plain", TaggedTopic: "tagged",
		Tag: &remotev1.ProtocolBodyTag{Id: proto.Uint32(tag), Payload: []byte("x")}, TimeoutMillis: 200}
	// no broker listens at the address: a probe that tried to perform anything would fail to connect, not be refused by name
	return &bs.Call{Action: &remotev1.ActorAction{Kind: &remotev1.ActorAction_ProtocolProbePair{ProtocolProbePair: pair}}, Opened: bs.Opened{BootstrapServers: []string{"127.0.0.1:1"}}}
}

// A paired probe cell the application does not build is refused by name (UNSUPPORTED) and nothing is sent in its place: not as ApiVersions, not as anything.
func TestAProbeCellTheApplicationDoesNotBuildIsRefusedByNameAndNeverRunAsAnotherOperation(t *testing.T) {
	client := NewConsumerClient(ConsumerHonest)
	unsupported := map[string]*bs.Call{
		"another API":                  probeCall(3, 12, remotev1.ProbeRoute_PROBE_ROUTE_ANY_BROKER, 65000),
		"a version out of range":       probeCall(0, 13, remotev1.ProbeRoute_PROBE_ROUTE_LEADER, 65000),
		"another route (Produce)":      probeCall(0, 9, remotev1.ProbeRoute_PROBE_ROUTE_CONNECTION_LOCAL, 65000),
		"another route (ApiVersions)":  probeCall(18, 3, remotev1.ProbeRoute_PROBE_ROUTE_LEADER, 65000),
		"a tag the codec cannot carry": probeCall(18, 3, remotev1.ProbeRoute_PROBE_ROUTE_CONNECTION_LOCAL, 2147483647),
	}
	for name, call := range unsupported {
		_, err := client.protocolProbePair(context.Background(), call)
		if !errors.Is(err, bs.ErrUnsupported) || !strings.Contains(err.Error(), "ProtocolProbePair") {
			t.Fatalf("%s is refused by name and never performed: %v", name, err)
		}
	}
	// a cell it builds is not refused: it goes on to perform the probe, which here fails to connect
	_, err := client.protocolProbePair(context.Background(), probeCall(18, 3, remotev1.ProbeRoute_PROBE_ROUTE_CONNECTION_LOCAL, 65000))
	if err == nil || errors.Is(err, bs.ErrUnsupported) {
		t.Fatalf("a cell the application builds is performed, not refused: %v", err)
	}
}
