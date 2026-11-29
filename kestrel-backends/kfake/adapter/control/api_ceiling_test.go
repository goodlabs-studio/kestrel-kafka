// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// rawExchange writes one NON-flexible request by hand (no client library, so nothing clamps what is sent to what a broker
// advertises) and returns the body of the answer, past its correlation id.
func rawExchange(t *testing.T, addr string, req kmsg.Request, version int16) []byte {
	t.Helper()
	return rawExchangeVia(t, func(a string) (net.Conn, error) { return net.DialTimeout("tcp", a, 5*time.Second) }, addr, req, version)
}

// rawExchange is rawExchange on the harness's network.
func (h *harness) rawExchange(addr string, req kmsg.Request, version int16) []byte {
	h.t.Helper()
	if h.vnet == nil {
		return rawExchange(h.t, addr, req, version)
	}
	return rawExchangeVia(h.t, func(a string) (net.Conn, error) { return h.vnet.DialContext(context.Background(), "tcp", a) }, addr, req, version)
}

func rawExchangeVia(t *testing.T, dial func(string) (net.Conn, error), addr string, req kmsg.Request, version int16) []byte {
	t.Helper()
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(version))
	frame = binary.BigEndian.AppendUint32(frame, 77)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff) // a null client id
	frame = append(frame, body...)
	c, err := dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(binary.BigEndian.AppendUint32(nil, uint32(len(frame)))); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(frame); err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	if _, err := io.ReadFull(c, size); err != nil {
		t.Fatalf("the broker answered nothing: %v", err)
	}
	answer := make([]byte, binary.BigEndian.Uint32(size))
	if _, err := io.ReadFull(c, answer); err != nil {
		t.Fatal(err)
	}
	if corr := binary.BigEndian.Uint32(answer[:4]); corr != 77 {
		t.Fatalf("the answer is for another request: correlation id %d", corr)
	}
	return answer[4:]
}

// advertisedMax is the maximum version of api that the broker at addr advertises, -1 when it advertises none.
func advertisedMax(t *testing.T, addr string, api int16) int16 {
	t.Helper()
	resp := kmsg.NewPtrApiVersionsResponse()
	resp.SetVersion(0)
	if err := resp.ReadFrom(rawExchange(t, addr, kmsg.NewPtrApiVersionsRequest(), 0)); err != nil {
		t.Fatal(err)
	}
	for _, k := range resp.ApiKeys {
		if k.ApiKey == api {
			return k.MaxVersion
		}
	}
	return -1
}

func (h *harness) setCeiling(t *testing.T, broker *uint32, api int32, max *int32) error {
	t.Helper()
	_, err := h.client.ExecuteMutation(context.Background(), &wire.ExecuteMutationRequest{SessionId: "s1",
		Mutation: &wire.ClusterMutation{Mutation: &wire.ClusterMutation_SetApiVersionCeiling_{
			SetApiVersionCeiling: &wire.ClusterMutation_SetApiVersionCeiling{BrokerId: broker, ApiKey: api, MaxVersion: max}}}})
	return err
}

func i32(v int32) *int32   { return &v }
func u32(v uint32) *uint32 { return &v }

// Given two brokers, when a ceiling is set for one broker and another for the cluster, then each broker advertises the lowered
// maximum (the broker's own before the cluster's), a ceiling never raises, a request above the advertised maximum is still
// accepted, an existing connection stays usable, and removing a ceiling restores the native maximum.
func TestAnAdvertisedCeilingLowersTheMaximumPerBrokerAndClusterWideAndEnforcesNothing(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(2, nil))
	b0, b1 := started.BootstrapAddresses[0], started.BootstrapAddresses[1]
	const produce, metadata = int32(0), int32(3)
	native := advertisedMax(t, b0, int16(produce))
	if native < 8 || advertisedMax(t, b1, int16(produce)) != native {
		t.Fatalf("both brokers start at the native maximum: %d", native)
	}
	live, err := kgo.NewClient(kgo.SeedBrokers(b0), kgo.DefaultProduceTopic("t"))
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	if err := produce_(live); err != nil {
		t.Fatal(err)
	}

	if err := h.setCeiling(t, u32(0), produce, i32(5)); err != nil {
		t.Fatal(err)
	}
	if got := advertisedMax(t, b0, int16(produce)); got != 5 {
		t.Fatalf("broker 0 advertises its own ceiling: %d", got)
	}
	if got := advertisedMax(t, b1, int16(produce)); got != native {
		t.Fatalf("broker 1 is untouched: %d", got)
	}
	if err := h.setCeiling(t, nil, produce, i32(7)); err != nil {
		t.Fatal(err)
	}
	if advertisedMax(t, b1, int16(produce)) != 7 || advertisedMax(t, b0, int16(produce)) != 5 {
		t.Fatalf("the cluster ceiling reaches broker 1 and the broker's own decides on broker 0")
	}
	if err := produce_(live); err != nil {
		t.Fatalf("a ceiling closes no connection: the live client still produces: %v", err)
	}

	if err := h.setCeiling(t, nil, produce, i32(1000)); err != nil {
		t.Fatal(err)
	}
	if got := advertisedMax(t, b1, int16(produce)); got != native {
		t.Fatalf("a ceiling above the native maximum raises nothing: %d", got)
	}

	// The ceiling is advertised, never enforced: Metadata v5 is natively supported and is answered above a ceiling of 3.
	if err := h.setCeiling(t, nil, metadata, i32(3)); err != nil {
		t.Fatal(err)
	}
	if got := advertisedMax(t, b1, int16(metadata)); got != 3 {
		t.Fatalf("Metadata is advertised at the ceiling: %d", got)
	}
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	if err := resp.ReadFrom(rawExchange(t, b1, req, 5)); err != nil || len(resp.Brokers) == 0 {
		t.Fatalf("a request above the advertised maximum is accepted if natively supported: %v %+v", err, resp)
	}

	// Removing a ceiling restores the native maximum (the broker's own first, then the cluster's).
	if err := h.setCeiling(t, u32(0), produce, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.setCeiling(t, nil, produce, nil); err != nil {
		t.Fatal(err)
	}
	if err := h.setCeiling(t, nil, metadata, nil); err != nil {
		t.Fatal(err)
	}
	if advertisedMax(t, b0, int16(produce)) != native || advertisedMax(t, b1, int16(metadata)) < 5 {
		t.Fatalf("removing the ceilings restores the native maxima")
	}

	if err := h.setCeiling(t, u32(9), produce, i32(5)); err == nil {
		t.Fatal("a ceiling for a broker the cluster does not have is an error, never a no-op")
	}
}

func produce_(cl *kgo.Client) error { return produce(cl, "v") }

// Given a ceiling on Produce and a rule that answers the first ApiVersions with UNSUPPORTED_VERSION, when a client asks twice, then
// the first answer is the error (the handshake fault takes precedence over the ceiling), the second advertises the ceiling again
// (the rule fired once and the ceiling was never removed), and the trace records the fault applied before apply.
func TestAMatchingHandshakeFaultTakesPrecedenceOverACeilingAndLeavesItInPlace(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	if err := h.setCeiling(t, nil, 0, i32(5)); err != nil {
		t.Fatal(err)
	}
	rule := &wire.FaultRule{
		RuleId: "handshake",
		Selector: &wire.RequestSelector{
			ApiKey: 18, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(35),
	}
	if _, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule}); err != nil {
		t.Fatal(err)
	}

	first := kmsg.NewPtrApiVersionsResponse()
	first.SetVersion(0)
	if err := first.ReadFrom(rawExchange(t, addr, kmsg.NewPtrApiVersionsRequest(), 0)); err != nil {
		t.Fatal(err)
	}
	if first.ErrorCode != 35 {
		t.Fatalf("the handshake fault answers the first ApiVersions with UNSUPPORTED_VERSION: %d", first.ErrorCode)
	}
	if got := advertisedMax(t, addr, 0); got != 5 {
		t.Fatalf("the ceiling is still in place once the rule has fired: %d", got)
	}
	events := h.collectUntil("s1", isApplied)
	applied := events[len(events)-1].GetFaultApplied()
	if applied.GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY || applied.GetActionKind() != "return-error" {
		t.Fatalf("the trace records the handshake fault: %v", applied)
	}
}
