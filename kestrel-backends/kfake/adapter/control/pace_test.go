// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Pacing shapes the broker's own bytes (in pieces with a gap, or at a rate) without changing or holding them back for ever: the
// answer is whole, in order, late, and recorded when its last byte is written. The client's socket is the witness.

func (h *harness) armPace(session, rule string, pace *wire.ConnectionRule_Pace) error {
	h.t.Helper()
	_, err := h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{
		SessionId: session, Rule: &wire.ConnectionRule{RuleId: rule, Count: 1, Action: &wire.ConnectionRule_Pace_{Pace: pace}},
	})
	return err
}

// whole is the answer an unshaped connection gives, byte for byte, for the same request.
func unshapedAnswer(t *testing.T) []byte {
	h := newHarness(t, control.Options{})
	started := h.start("plain", spec(1, nil))
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(apiVersionsFrame())
	got, _ := readFor(rc.conn, holdSettle, frameSize(t))
	return got
}

func TestFragmentedOutputDeliversTheWholeAnswerInPiecesAndRecordsItOnceWhenItIsWritten(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	tl := h.follow("s1")
	chunk := uint32(full / 5)
	if err := h.armPace("s1", "frag", &wire.ConnectionRule_Pace{ChunkBytes: u32(chunk), GapMillis: u32(120), ReleaseAfterMillis: 10000}); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, started.BootstrapAddresses[0])
	sent := time.Now()
	rc.send(apiVersionsFrame())

	first, ended := readFor(rc.conn, 60*time.Millisecond, full)
	if ended || len(first) == 0 || len(first) > int(chunk) {
		t.Fatalf("the first piece arrives at once and is at most %d bytes: %d, ended=%v", chunk, len(first), ended)
	}
	if n := count(tl.snapshot(), isWritten); n != 0 {
		t.Fatalf("a response not yet fully written is not recorded as written: %d", n)
	}
	rest, ended := readFor(rc.conn, 5*time.Second, full-len(first))
	whole := append(first, rest...)
	if ended || len(whole) != full {
		t.Fatalf("the whole answer arrives: %d of %d bytes, ended=%v", len(whole), full, ended)
	}
	if elapsed := time.Since(sent); elapsed < 4*120*time.Millisecond-60*time.Millisecond {
		t.Fatalf("five pieces with 120 ms between them take at least 480 ms: %s", elapsed)
	}
	tl.await("the response once its last byte is written", isWritten)
	if n := count(tl.snapshot(), isWritten); n != 1 {
		t.Fatalf("recorded once: %d", n)
	}
	if !bytes.Equal(whole[:4], unshapedAnswer(t)[:4]) {
		t.Fatalf("the frame's size prefix is the broker's own")
	}
}

func TestThrottledOutputPacesTheAnswerAndIsReleasedByItsBound(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	// The whole answer at this rate would take four seconds, the bound is 600 ms: the rest is written at once after it.
	if err := h.armPace("s1", "slow", &wire.ConnectionRule_Pace{BytesPerSecond: u64(uint64(full) / 4), ReleaseAfterMillis: 600}); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, started.BootstrapAddresses[0])
	sent := time.Now()
	rc.send(apiVersionsFrame())
	first, _ := readFor(rc.conn, 100*time.Millisecond, full)
	if len(first) >= full {
		t.Fatalf("a throttled answer is not in at once: %d of %d", len(first), full)
	}
	rest, ended := readFor(rc.conn, 5*time.Second, full-len(first))
	if ended || len(first)+len(rest) != full {
		t.Fatalf("the whole answer arrives once the pacing is released: %d of %d, ended=%v", len(first)+len(rest), full, ended)
	}
	if elapsed := time.Since(sent); elapsed < 500*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("the answer arrives after the bound (600 ms) and long before an unreleased throttle would finish (4 s): %s", elapsed)
	}
}

func TestAPaceNamesExactlyOneShapeAndABoundOrIsRefused(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	for name, pace := range map[string]*wire.ConnectionRule_Pace{
		"no shape":          {ReleaseAfterMillis: 1000},
		"both shapes":       {ChunkBytes: u32(4), GapMillis: u32(10), BytesPerSecond: u64(10), ReleaseAfterMillis: 1000},
		"chunk without gap": {ChunkBytes: u32(4), ReleaseAfterMillis: 1000},
		"no bound":          {ChunkBytes: u32(4), GapMillis: u32(10)},
		"zero rate":         {BytesPerSecond: u64(0), ReleaseAfterMillis: 1000},
	} {
		if err := h.armPace("s1", "bad-"+name, pace); err == nil {
			t.Fatalf("%s must be refused", name)
		}
	}
}
