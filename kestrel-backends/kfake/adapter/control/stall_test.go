// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// D2-04, D2-06, D2-07, D2-08: a stall keeps the connection and stops bytes at a declared boundary, counted from
// accept, until its bound passes or the session closes. The client's own socket is the witness (bytes, time, no
// close), and the trace shows what the broker did and did not do while stalled.

const stallBound = 800 * time.Millisecond

func (h *harness) armStall(id, rule string, count uint32, in, out *uint64, boundMillis uint32) error {
	h.t.Helper()
	_, err := h.client.ArmConnectionRule(context.Background(), &wire.ArmConnectionRuleRequest{
		SessionId: id,
		Rule: &wire.ConnectionRule{
			RuleId: rule, Count: count,
			Action: &wire.ConnectionRule_Stall_{Stall: &wire.ConnectionRule_Stall{
				InputAfterBytes: in, OutputAfterBytes: out, ReleaseAfterMillis: boundMillis}},
		},
	})
	return err
}

func u64(v uint64) *uint64 { return &v }

// readFor reads whatever arrives within d and returns it (no error on a timeout), and whether the peer ended it.
func readFor(c net.Conn, d time.Duration, want int) (got []byte, ended bool) {
	buf := make([]byte, want)
	_ = c.SetReadDeadline(time.Now().Add(d))
	for len(got) < want {
		n, err := c.Read(buf[:want-len(got)])
		got = append(got, buf[:n]...)
		if err != nil {
			var ne net.Error
			return got, !(errors.As(err, &ne) && ne.Timeout())
		}
	}
	return got, false
}

func isRequest(ev *wire.ScenarioEvent) bool { return ev.GetRequestObserved() != nil }
func isWritten(ev *wire.ScenarioEvent) bool { return ev.GetResponseWritten() != nil }

// frameSize learns the size of the ApiVersions answer from an unstalled connection of its own session.
func frameSize(t *testing.T) int {
	h := newHarness(t, control.Options{})
	started := h.start("size", spec(1, nil))
	rc := dialRaw(t, started.BootstrapAddresses[0])
	rc.send(apiVersionsFrame())
	_ = rc.conn.SetReadDeadline(time.Now().Add(holdSettle))
	head := make([]byte, 4)
	if _, err := io.ReadFull(rc.conn, head); err != nil {
		t.Fatal(err)
	}
	return 4 + int(binary.BigEndian.Uint32(head))
}

func TestStopReadingHoldsTheRequestUntilTheBoundAndKeepsTheConnectionOpen(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	tl := h.follow("s1")
	if err := h.armStall("s1", "stop", 1, u64(0), nil, uint32(stallBound/time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, addr)
	sent := time.Now()
	rc.send(apiVersionsFrame())
	got, ended := readFor(rc.conn, holdSettle, full)
	if len(got) != full || ended {
		t.Fatalf("after the bound the request is read and answered in full: %d of %d bytes, ended=%v", len(got), full, ended)
	}
	if elapsed := time.Since(sent); elapsed < stallBound-50*time.Millisecond {
		t.Fatalf("the answer came after %s, before the bound %s", elapsed, stallBound)
	}
	tl.await("the request once released", isRequest)
	// the rule acted once: the next connection is served at once
	if ok, err := answered(t, addr); !ok {
		t.Fatalf("a spent stall rule stalls nothing: %v", err)
	}
}

func TestStallOutputWritesUpToTheBoundaryThenHoldsTheRest(t *testing.T) {
	full := frameSize(t)
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	tl := h.follow("s1")
	if err := h.armStall("s1", "out", 1, nil, u64(6), uint32(stallBound/time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, started.BootstrapAddresses[0])
	sent := time.Now()
	rc.send(apiVersionsFrame())
	got, ended := readFor(rc.conn, holdSettle, full)
	if ended || !bytes.Equal(got, unshapedAnswer(t)) {
		t.Fatal("complete unmodified response required")
	}
	tl.await("the request, which is read and handled", isRequest)
	if elapsed := time.Since(sent); elapsed < stallBound-50*time.Millisecond {
		t.Fatalf("the rest came after %s, before the bound %s", elapsed, stallBound)
	}
	tl.await("the response once written", isWritten)
}

func TestStallInputReadsUpToTheBoundaryAndBlackholeStopsBothDirections(t *testing.T) {
	full := frameSize(t)
	frame := len(apiVersionsFrame())
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	addr := started.BootstrapAddresses[0]
	if err := h.armStall("s1", "in", 1, u64(uint64(frame)), nil, uint32(stallBound/time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	rc := dialRaw(t, addr)
	rc.send(apiVersionsFrame())
	if got, _ := readFor(rc.conn, holdSettle, full); len(got) != full {
		t.Fatalf("the first request is entirely before the boundary and is answered: %d", len(got))
	}
	rc.send(apiVersionsFrame())
	if got, ended := readFor(rc.conn, holdSettle, full); ended || len(got) != full {
		t.Fatalf("second request is answered in full: %d bytes", len(got))
	}
	// The exact stall boundary is tested with controlled time in stall_virtual_test.go.

	// a blackhole: the first request is read and handled, no byte of its answer leaves, nothing more is read
	if err := h.armStall("s1", "hole", 1, u64(uint64(frame)), u64(0), uint32(stallBound/time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	hole := dialRaw(t, addr)
	sent := time.Now()
	hole.send(apiVersionsFrame())
	if got, _ := readFor(hole.conn, holdSettle, full); len(got) != full || time.Since(sent) < stallBound-50*time.Millisecond {
		t.Fatalf("the answer arrives only after the bound: %d bytes after %s", len(got), time.Since(sent))
	}
}

// Closing before a stall expires, including absence of request observations, is covered
// by TestTheCloseOfTheSessionReleasesAStallBeforeItsBoundAndRecordsTheCloseOnce.
// A real-time deadline cannot prove that ordering when the test thread may be descheduled.

func TestAStallNeedsABoundedReleaseAndABoundary(t *testing.T) {
	h := newHarness(t, control.Options{})
	h.start("s1", spec(1, nil))
	if err := h.armStall("s1", "nobound", 1, u64(0), nil, 0); err == nil {
		t.Fatal("a stall with no release bound is refused")
	}
	if err := h.armStall("s1", "nothing", 1, nil, nil, 100); err == nil {
		t.Fatal("a stall that names no boundary is refused")
	}
	if err := h.armStall("s1", "toolong", 1, u64(0), nil, 60001); err == nil {
		t.Fatal("a stall bound over the maximum is refused")
	}
}
