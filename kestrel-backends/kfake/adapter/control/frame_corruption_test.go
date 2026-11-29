// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"encoding/binary"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func corruptFrame(mode wire.RuleAction_PatchResponse_FrameCorruption) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_CorruptFrame{
		CorruptFrame: &wire.RuleAction_PatchResponse_CorruptFrame{Mode: mode}}}
}

// spoiledFrame is what one Metadata request got back, as bytes: the length the frame declared, what arrived of it, and whether the
// connection ended before the frame did.
type spoiledFrame struct {
	declared uint32
	body     []byte
	cut      bool
}

func rawMetadataFrame(t *testing.T, addr string) spoiledFrame {
	t.Helper()
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(5)
	frame := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, 5)
	frame = binary.BigEndian.AppendUint32(frame, 77)
	frame = binary.BigEndian.AppendUint16(frame, 0xffff)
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
	out := spoiledFrame{declared: binary.BigEndian.Uint32(size)}
	out.body = make([]byte, out.declared)
	n, err := io.ReadFull(c, out.body)
	out.body = out.body[:n]
	out.cut = err != nil
	return out
}

func (f spoiledFrame) decodes() bool {
	if f.cut || len(f.body) < 4 {
		return false
	}
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(5)
	return resp.ReadFrom(f.body[4:]) == nil && len(resp.Brokers) > 0
}

// Given a rule that spoils the first Metadata answer, when a client reads the frame, then a wrong correlation id arrives whole
// with another id, a garbage body arrives whole with the right id and does not decode, and a truncated frame arrives cut with
// the connection lost; the next answer is the genuine one, the two whole frames are the recorded response of their request and
// the truncated one is not, and the close of its connection is caused by the fault.
func TestAFrameCorruptionSpoilsOneEncodedAnswerAndNothingElse(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	if genuine := rawMetadataFrame(t, addr); !genuine.decodes() || binary.BigEndian.Uint32(genuine.body[:4]) != 77 {
		t.Fatalf("the genuine answer decodes and answers request 77")
	}

	cases := []struct {
		id   string
		mode wire.RuleAction_PatchResponse_FrameCorruption
	}{
		{"wrong", wire.RuleAction_PatchResponse_FRAME_CORRUPTION_WRONG_CORRELATION_ID},
		{"garbage", wire.RuleAction_PatchResponse_FRAME_CORRUPTION_GARBAGE_BODY},
		{"truncate", wire.RuleAction_PatchResponse_FRAME_CORRUPTION_TRUNCATE},
	}
	for _, tc := range cases {
		h.armPatch(t, patchRule(tc.id, 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, corruptFrame(tc.mode)))
		spoiled := rawMetadataFrame(t, addr)
		switch tc.id {
		case "wrong":
			if spoiled.cut || uint32(len(spoiled.body)) != spoiled.declared || binary.BigEndian.Uint32(spoiled.body[:4]) == 77 {
				t.Fatalf("a whole frame with another correlation id: %+v", spoiled)
			}
		case "garbage":
			if spoiled.cut || binary.BigEndian.Uint32(spoiled.body[:4]) != 77 || spoiled.decodes() {
				t.Fatalf("a whole frame, the right id and a body that does not decode: %+v", spoiled)
			}
		case "truncate":
			if !spoiled.cut || uint32(len(spoiled.body)) >= spoiled.declared {
				t.Fatalf("a frame cut short by a lost connection: %+v", spoiled)
			}
		}
		if again := rawMetadataFrame(t, addr); !again.decodes() {
			t.Fatalf("%s: the rule fired once and the next answer is the genuine one", tc.id)
		}
	}

	events := h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetFaultApplied() != nil && ev.GetFaultApplied().GetRuleId() == "truncate"
	})
	// Once the truncating fault has been applied, its close follows; read until it does.
	events = h.collectUntil("s1", func(ev *wire.ScenarioEvent) bool {
		return ev.GetConnectionClosed() != nil && ev.GetConnectionClosed().GetReason() == wire.ConnectionCloseReason_CONNECTION_CLOSE_REASON_FAULT
	})
	appliedBy := map[string]*wire.ScenarioEvent{}
	for _, ev := range events {
		if fa := ev.GetFaultApplied(); fa != nil {
			appliedBy[fa.GetRuleId()] = ev
		}
	}
	for _, id := range []string{"wrong", "garbage", "truncate"} {
		applied := appliedBy[id]
		if applied == nil || applied.GetFaultApplied().GetPhase() != wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND {
			t.Fatalf("the trace records %s applied at before-send: %v", id, applied)
		}
		request := applied.GetFaultApplied().GetRequestId()
		var written, closedByFault bool
		for _, ev := range events {
			if rw := ev.GetResponseWritten(); rw != nil && rw.GetRequestId() == request {
				written = true
				if ev.GetCausedBy() != applied.GetEventId() {
					t.Fatalf("%s: the recorded response is caused by the fault", id)
				}
			}
			if cc := ev.GetConnectionClosed(); cc != nil && cc.GetRequestId() == request && ev.GetCausedBy() == applied.GetEventId() {
				closedByFault = true
			}
		}
		if id == "truncate" {
			if written || !closedByFault {
				t.Fatalf("a truncated frame is never a recorded response and its close is caused by the fault: written=%v closed=%v", written, closedByFault)
			}
		} else if !written {
			t.Fatalf("%s: a whole frame is the recorded response of its request", id)
		}
	}
}

func truncateKeeping(keep *uint32) *patch {
	return &patch{Patch: &wire.RuleAction_PatchResponse_Patch_CorruptFrame{
		CorruptFrame: &wire.RuleAction_PatchResponse_CorruptFrame{
			Mode: wire.RuleAction_PatchResponse_FRAME_CORRUPTION_TRUNCATE, KeepBytes: keep}}}
}

// Given a truncating rule with keep_bytes, when a client reads the answer, then exactly that many bytes of the frame, its length
// prefix included, arrive before the connection is lost (the original keeps nine: the prefix, the correlation id and one byte); a
// value at or past the frame cuts it one byte short, and a rule without it still cuts at half of the frame.
func TestATruncatedAnswerKeepsExactlyTheBytesAskedFor(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	genuine := rawMetadataFrame(t, addr)
	frameLen := 4 + int(genuine.declared)

	keep := func(n uint32) *uint32 { return &n }
	for i, tc := range []struct {
		keep *uint32
		want int
	}{{keep(9), 9}, {keep(5), 5}, {keep(1 << 20), frameLen - 1}, {nil, 4 + (frameLen-4)/2}} {
		id := "keep-" + string(rune('a'+i))
		h.armPatch(t, patchRule(id, 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, truncateKeeping(tc.keep)))
		got := rawMetadataFrame(t, addr)
		// rawMetadataFrame reads the 4-byte prefix first: what arrived of the frame is the prefix and the body it read.
		if !got.cut || 4+len(got.body) != tc.want {
			t.Fatalf("case %d: %d bytes of the frame arrived (cut=%v), want %d", i, 4+len(got.body), got.cut, tc.want)
		}
		if again := rawMetadataFrame(t, addr); !again.decodes() {
			t.Fatalf("case %d: the rule fired once", i)
		}
	}
}

func TestKeepBytesIsRefusedWhereItHasNoMeaningOrIsOutOfBounds(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	zero, huge := uint32(0), uint32(1<<20+1)
	one := uint32(9)
	garbage := &patch{Patch: &wire.RuleAction_PatchResponse_Patch_CorruptFrame{CorruptFrame: &wire.RuleAction_PatchResponse_CorruptFrame{
		Mode: wire.RuleAction_PatchResponse_FRAME_CORRUPTION_GARBAGE_BODY, KeepBytes: &one}}}
	for name, p := range map[string]*patch{"zero": truncateKeeping(&zero), "beyond the bound": truncateKeeping(&huge), "on a garbage body": garbage} {
		_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1",
			Rule: patchRule("bad-"+name, 3, wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, p)})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: %v, want InvalidArgument", name, err)
		}
	}
}
