// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Pacing and the broker-scoped stop-reading rules at exact virtual instants (see stall_virtual_test.go for the transport).
// Real-TCP twins are named at each test.

// Fragmented output delivers the whole answer in pieces of exactly the chunk size, the first at once and one more every gap
// exactly, the last holding the remainder; the response is recorded as written once, when its last byte is written and not before.
// Twin: TestFragmentedOutputDeliversTheWholeAnswerInPiecesAndRecordsItOnceWhenItIsWritten.
func TestFragmentedOutputDeliversExactPiecesAtExactGapsAndRecordsTheWriteWhenTheLastByteIsOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gap = 120 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		want := h.unshaped(started.BootstrapAddresses[0])
		full := len(want)
		tl := h.follow("s1")
		synctest.Wait()
		writes := count(tl.snapshot(), isWritten)
		chunk := full / 5
		if err := h.armPace("s1", "frag", &wire.ConnectionRule_Pace{ChunkBytes: u32(uint32(chunk)), GapMillis: u32(120), ReleaseAfterMillis: 10000}); err != nil {
			t.Fatal(err)
		}
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(apiVersionsFrame())
		synctest.Wait()

		pieces := 0
		for remaining := full; remaining > 0; remaining -= chunk {
			size := chunk
			if remaining < size {
				size = remaining
			}
			arrivals, ended := rd.snapshot()
			if ended || len(arrivals) != pieces+1 {
				t.Fatalf("at +%v there are %d pieces, want %d: ended=%v", time.Since(sent), len(arrivals), pieces+1, ended)
			}
			last := arrivals[pieces]
			if len(last.data) != size || last.at.Sub(sent) != time.Duration(pieces)*gap {
				t.Fatalf("piece %d is %d bytes at +%v, want %d bytes at +%v", pieces, len(last.data), last.at.Sub(sent), size, time.Duration(pieces)*gap)
			}
			if remaining > size { // not the last piece: until the next gap has passed exactly, nothing more is out and nothing is written
				if n := count(tl.snapshot(), isWritten); n != writes {
					t.Fatalf("a response not yet fully written is recorded as written after piece %d", pieces)
				}
				time.Sleep(gap - time.Nanosecond)
				synctest.Wait()
				if arrivals, _ := rd.snapshot(); len(arrivals) != pieces+1 {
					t.Fatalf("the next piece arrived one nanosecond before its gap had passed")
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
			}
			pieces++
		}
		if want := (full + chunk - 1) / chunk; pieces != want || pieces < 5 {
			t.Fatalf("a fifth of the answer at a time, remainder last, is %d pieces: %d", want, pieces)
		}
		arrivals, _ := rd.snapshot()
		if got := join(arrivals); !bytes.Equal(got, want) {
			t.Fatalf("the pieces are the broker's own answer, whole and in order: %d of %d bytes", len(got), full)
		}
		synctest.Wait()
		if n := count(tl.snapshot(), isWritten); n != writes+1 {
			t.Fatalf("recorded once: %d new", n-writes)
		}
	})
}

// A throttled answer is released by its bound exactly: pieces of the throttle's own size at its own interval until the bound,
// nothing beyond what the rate allows one nanosecond before it, and the rest whole at the bound. Twin:
// TestThrottledOutputPacesTheAnswerAndIsReleasedByItsBound.
func TestThrottledOutputFollowsItsRateExactlyAndIsReleasedAtItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 600 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		want := h.unshaped(started.BootstrapAddresses[0])
		full := len(want)
		rate := uint64(full) / 4
		// The throttle writes a twentieth of a second of its rate at a time, at the interval that rate implies.
		chunk := int(rate / 20)
		interval := time.Duration(float64(chunk) / float64(rate) * float64(time.Second))
		pieces := int((bound-1)/interval) + 1 // the writes made strictly before the bound: at 0, interval, 2*interval, ...
		if err := h.armPace("s1", "slow", &wire.ConnectionRule_Pace{BytesPerSecond: u64(rate), ReleaseAfterMillis: uint32(bound / time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(apiVersionsFrame())
		synctest.Wait()
		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		arrivals, ended := rd.snapshot()
		if ended || len(arrivals) != pieces {
			t.Fatalf("one nanosecond before the bound there are %d pieces, want %d (chunk %d every %v): ended=%v", len(arrivals), pieces, chunk, interval, ended)
		}
		for i, a := range arrivals {
			if len(a.data) != chunk || a.at.Sub(sent) != time.Duration(i)*interval {
				t.Fatalf("piece %d is %d bytes at +%v, want %d bytes at +%v", i, len(a.data), a.at.Sub(sent), chunk, time.Duration(i)*interval)
			}
		}
		if rd.total() >= full {
			t.Fatalf("a throttled answer is not in before its bound: %d of %d", rd.total(), full)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, ended = rd.snapshot()
		if got := join(arrivals); ended || !bytes.Equal(got, want) {
			t.Fatalf("the whole answer, in order, once the pacing is released: %d of %d bytes, ended=%v", len(got), full, ended)
		}
		for i, a := range arrivals[pieces:] {
			if a.at.Sub(sent) != bound {
				t.Fatalf("piece %d arrived at +%v, after the bound it must be at exactly +%v", pieces+i, a.at.Sub(sent), bound)
			}
		}
	})
}

// A connection rule scoped to one broker stops only that broker's new connections; the stopped one is deaf until the rule's bound
// exactly. Twin: TestAConnectionRuleScopedToABrokerActsOnThatBrokersNewConnectionsOnly.
func TestAConnectionRuleScopedToABrokerStopsThatBrokersNewConnectionsUntilTheBoundExactly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 20 * time.Second
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(2))
		want := h.unshaped(started.BootstrapAddresses[0])
		one := int32(1)
		if err := h.armStopReading("scoped", &one, false, uint32(bound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		other := h.dialRaw(started.BootstrapAddresses[0])
		od := readAll(other.conn)
		other.send(apiVersionsFrame())
		synctest.Wait()
		if got, _ := od.snapshot(); len(got) != 1 || !bytes.Equal(got[0].data, want) {
			t.Fatalf("broker 0 is not the scoped broker and serves at once: %+v", got)
		}
		scoped := h.dialRaw(started.BootstrapAddresses[1])
		sd := readAll(scoped.conn)
		sent := time.Now()
		written := scoped.sendAsync(apiVersionsFrame())
		synctest.Wait()
		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if got, ended := sd.snapshot(); len(got) != 0 || ended || !pending(written) {
			t.Fatalf("broker 1 stopped reading until its bound: %+v ended=%v", got, ended)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if got, _ := sd.snapshot(); len(got) != 1 || !bytes.Equal(got[0].data, want) || got[0].at.Sub(sent) != bound {
			t.Fatalf("broker 1 answers at its bound exactly: %+v", got)
		}
	})
}

// A stop-reading that includes open connections makes only the scoped broker's open connections deaf, and disarming releases what
// it held at that instant, long before its bound. Twin: TestStopReadingThatIncludesOpenConnectionsHoldsOnlyTheScopedBrokersAndIsReleasedByDisarming.
func TestStopReadingThatIncludesOpenConnectionsHoldsOnlyTheScopedBrokersUntilDisarmed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 30 * time.Second
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(2))
		tl := h.follow("s1")
		zero := int32(0)
		stalled := h.dialRaw(started.BootstrapAddresses[0])
		healthy := h.dialRaw(started.BootstrapAddresses[1])
		sd, hd := readAll(stalled.conn), readAll(healthy.conn)
		stalled.send(apiVersionsFrame())
		healthy.send(apiVersionsFrame())
		synctest.Wait()
		if sd.total() == 0 || hd.total() == 0 {
			t.Fatalf("premise: both open connections are served: %d, %d", sd.total(), hd.total())
		}
		want := join(func() []arrival { a, _ := hd.snapshot(); return a }())

		if err := h.armStopReading("deaf", &zero, true, uint32(bound/time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		ev := tl.await("the open connection stalled", func(ev *wire.ScenarioEvent) bool { return ev.GetConnectionStalled() != nil })
		if ev.GetConnectionStalled().GetRuleId() != "deaf" || ev.GetConnectionStalled().GetConnectionId() == "" {
			t.Fatalf("the witness names the rule and the connection: %v", ev)
		}
		before := count(tl.snapshot(), isRequest)
		sdBefore, hdBefore := sd.total(), hd.total()
		start := time.Now()
		written := stalled.sendAsync(apiVersionsFrame())
		healthy.send(apiVersionsFrame())
		synctest.Wait()
		if hd.total() != hdBefore+len(want) {
			t.Fatalf("the other broker's open connection is served at once: %d new bytes", hd.total()-hdBefore)
		}
		time.Sleep(time.Minute/2 - time.Nanosecond) // one nanosecond before the bound
		synctest.Wait()
		if sd.total() != sdBefore {
			t.Fatalf("the open connection of the scoped broker is deaf: %d new bytes", sd.total()-sdBefore)
		}
		if n := count(tl.snapshot(), isRequest); n != before+1 {
			t.Fatalf("only the healthy request was read: %d new requests", n-before)
		}
		if n := count(tl.snapshot(), func(ev *wire.ScenarioEvent) bool { return ev.GetConnectionStalled() != nil }); n != 1 {
			t.Fatalf("only the scoped broker's connection is a stalled one: %d", n)
		}
		_ = written

		released := time.Now()
		if released.Sub(start) >= bound {
			t.Fatalf("premise: the rule is disarmed before its own bound")
		}
		if _, err := h.client.DisarmRule(t.Context(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: "deaf"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if sd.total() != sdBefore+len(want) {
			t.Fatalf("disarming releases what the rule held back: %d new bytes of %d", sd.total()-sdBefore, len(want))
		}
		if elapsed := time.Since(released); elapsed != 0 {
			t.Fatalf("the release was not at the instant of the disarm: %v", elapsed)
		}
	})
}

// An open connection is untouched without include_open, and include_open is refused where it has no meaning. Twin:
// TestAnOpenConnectionIsNotStalledUnlessTheRuleAsksAndTheAskIsRefusedWhereItHasNoMeaning.
func TestAnOpenConnectionIsNotStalledUnlessTheRuleAsksOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		open := h.dialRaw(started.BootstrapAddresses[0])
		od := readAll(open.conn)
		open.send(apiVersionsFrame())
		synctest.Wait()
		first := od.total()
		if first == 0 {
			t.Fatal("premise: the open connection is served")
		}
		if err := h.armStopReading("future", nil, false, 20000); err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		open.send(apiVersionsFrame())
		synctest.Wait()
		if arrivals, _ := od.snapshot(); od.total() != 2*first || arrivals[len(arrivals)-1].at != now {
			t.Fatalf("a rule that does not include open connections leaves them alone, and the answer is at once: %d bytes", od.total())
		}
		_, err := h.client.ArmConnectionRule(t.Context(), &wire.ArmConnectionRuleRequest{SessionId: "s1",
			Rule: &wire.ConnectionRule{RuleId: "out", Count: 1, IncludeOpen: true,
				Action: &wire.ConnectionRule_Stall_{Stall: &wire.ConnectionRule_Stall{OutputAfterBytes: u64(0), ReleaseAfterMillis: 1000}}}})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("include_open on a stall of output: %v, want InvalidArgument", err)
		}
	})
}
