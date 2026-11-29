// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// C157 (fault.connection.fragment-output.v1 and fault.connection.throttle-output.v1): the real host and the real sidecar. A client
// that dials a broker raw is the witness: the broker's answer is whole and in order, but in pieces and late.

func fragmentAction(chunk, gap, bound uint32) *remotev1.ConnectionActionSpec {
	return &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_FragmentOutput{
		FragmentOutput: &remotev1.FragmentOutputAction{ChunkBytes: u32(chunk), GapMillis: u32(gap), ReleaseAfterMillis: u32(bound)}}}
}

func throttleAction(rate uint64, bound uint32) *remotev1.ConnectionActionSpec {
	return &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_ThrottleOutput{
		ThrottleOutput: &remotev1.ThrottleOutputAction{BytesPerSecond: u64(rate), ReleaseAfterMillis: u32(bound)}}}
}

// readReply reads one whole reply frame and says when its first byte and its last arrived.
func readReply(t *testing.T, addr string, send func()) (frame int, first, last time.Duration) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	sent := time.Now()
	if _, err := conn.Write(apiVersionsFrame()); err != nil {
		t.Fatal(err)
	}
	if send != nil {
		send()
	}
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	one := make([]byte, 1)
	if _, err := io.ReadFull(conn, one); err != nil {
		t.Fatal(err)
	}
	first = time.Since(sent)
	head := make([]byte, 3)
	if _, err := io.ReadFull(conn, head); err != nil {
		t.Fatal(err)
	}
	size := int(uint32(one[0])<<24 | uint32(head[0])<<16 | uint32(head[1])<<8 | uint32(head[2]))
	if _, err := io.ReadFull(conn, make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	return 4 + size, first, time.Since(sent)
}

func TestC157_aPacingRuleIsArmedWithEveryFieldStatedAndTheSidecarWritesTheAnswerWholeInPiecesAndLate(t *testing.T) {
	f := newFixture(t)
	opened := f.create(t, "k1")
	id := opened.GetSessionId()
	addr := opened.GetBootstrapServers()[0]
	frame, _, plain := readReply(t, addr, nil)

	invalid := map[string]*remotev1.ConnectionRuleSpec{
		"no chunk":   connRule("x1", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_FragmentOutput{FragmentOutput: &remotev1.FragmentOutputAction{GapMillis: u32(10), ReleaseAfterMillis: u32(1000)}}}),
		"no bound":   connRule("x2", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_FragmentOutput{FragmentOutput: &remotev1.FragmentOutputAction{ChunkBytes: u32(4), GapMillis: u32(10)}}}),
		"zero chunk": connRule("x3", 1, fragmentAction(0, 10, 1000)),
		"no rate":    connRule("x4", 1, &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_ThrottleOutput{ThrottleOutput: &remotev1.ThrottleOutputAction{ReleaseAfterMillis: u32(1000)}}}),
		"zero rate":  connRule("x5", 1, throttleAction(0, 1000)),
	}
	n := 0
	for name, rule := range invalid {
		n++
		key := "bad" + string(rune('a'+n))
		if _, err := f.armConnRaw(id, key, rule); kindOf(t, err) != remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s must be refused invalid-argument: %v", name, err)
		}
		f.assertNoRecord(t, id, key)
	}

	chunk := uint32(frame / 5)
	f.armConn(t, id, "a1", connRule("frag", 1, fragmentAction(chunk, 120, 10000)))
	size, first, last := readReply(t, addr, nil)
	if size != frame {
		t.Fatalf("the answer is the broker's own, whole: %d bytes, not %d", size, frame)
	}
	if first > 100*time.Millisecond || last-first < 4*120*time.Millisecond-80*time.Millisecond {
		t.Fatalf("the first byte comes at once and the rest after four gaps: first %s, last %s (unshaped %s)", first, last, plain)
	}

	f.armConn(t, id, "a2", connRule("slow", 1, throttleAction(uint64(frame/4), 600)))
	size, _, last = readReply(t, addr, nil)
	if size != frame || last < 500*time.Millisecond || last > 3*time.Second {
		t.Fatalf("a throttle (4 s for the frame) is released by its bound (600 ms): %d bytes after %s", size, last)
	}
}
