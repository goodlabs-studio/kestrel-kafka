// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// flexibleExchange writes one request with the header a flexible version has (a tag buffer after the client id) and returns the
// body of its answer after the correlation id and the answer's own tag buffer.
func flexibleExchange(t *testing.T, addr string, req kmsg.Request, version int16) []byte {
	t.Helper()
	frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(version))
	frame = binary.BigEndian.AppendUint32(frame, 78)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff)
	frame = append(frame, 0) // no tagged fields in the header
	frame = append(frame, req.AppendTo(nil)...)
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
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
	return answer[5:] // correlation id and the tag buffer of a flexible response header
}

// Given a rule that answers the first PushTelemetry with a quota error, the answer carries it, and the next push is the cluster's own.
func TestAPushTelemetryIsAnsweredWithAQuotaErrorBeforeItIsApplied(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, &wire.KafkaRelease{Major: 4, Minor: 0}))
	h.arm("s1", &wire.FaultRule{
		RuleId:   "quota",
		Selector: &wire.RequestSelector{ApiKey: 72, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action:   returnError(89),
	})
	push := kmsg.NewPtrPushTelemetryRequest()
	push.ClientInstanceID = [16]byte{1}
	code := func() int16 {
		resp := kmsg.NewPtrPushTelemetryResponse()
		resp.SetVersion(0)
		if err := resp.ReadFrom(flexibleExchange(t, started.BootstrapAddresses[0], push, 0)); err != nil {
			t.Fatal(err)
		}
		return resp.ErrorCode
	}
	if got := code(); got != 89 {
		t.Fatalf("the first push is answered with THROTTLING_QUOTA_EXCEEDED: %d", got)
	}
	if got := code(); got == 89 {
		t.Fatalf("the rule fires once: the next push is the cluster's own: %d", got)
	}
}

// A release whose brokers do not serve PushTelemetry (3.7) cannot honour a rule on it: it is refused naming the cell, never armed to
// wait for a request that cannot come.
func TestARuleOnAnApiTheKafkaReleaseDoesNotServeIsRefusedNamingTheCell(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	err, trailer := h.tryArm(&wire.FaultRule{
		RuleId:   "quota",
		Selector: &wire.RequestSelector{ApiKey: 72, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER},
		Phase:    wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action:   returnError(89),
	}, "s1")
	if err == nil {
		t.Fatal("a rule on an API the release does not serve must be refused")
	}
	detail := typed(t, err, trailer)
	if got := detail.GetMissingCapabilityIds(); len(got) != 1 || got[0] != "fault.before-apply.error.api-72.code-89" {
		t.Fatalf("it names exactly the cell: %v", got)
	}
}
