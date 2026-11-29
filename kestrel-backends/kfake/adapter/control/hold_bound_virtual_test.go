// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// The timed holds of hold_bound_test.go at exact virtual instants. Time in a bubble passes only when every goroutine is blocked, so
// "held one nanosecond before the bound" and "released at the bound" are distinct states a test can observe, and every absence
// assertion is made after synctest.Wait, when nothing else can still be on its way. Real-TCP twins: the OverRealTCP tests of
// hold_bound_test.go.

// A hold with a bound released by nobody is held until the bound exactly: one nanosecond before it nothing is applied and
// nothing is answered, at it the request is applied once and the client answered at that instant, and the single resolution
// says BOUND_EXPIRED.
func TestATimedRequestHoldIsHeldUntilItsBoundExactlyThenReleasedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 600 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(rawProduceFrame(1, "timed"))
		tl.await("the hold is established", isApplied)
		synctest.Wait()

		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if got := h.highWatermark(started.BootstrapAddresses); got != 0 {
			t.Fatalf("a held request is not applied before its bound: end offset %d", got)
		}
		if arrivals, ended := rd.snapshot(); len(arrivals) != 0 || ended {
			t.Fatalf("the client was answered one nanosecond before the bound: %+v ended=%v", arrivals, ended)
		}
		if n := count(tl.snapshot(), isHoldResolved); n != 0 {
			t.Fatalf("a hold resolved one nanosecond before its bound: %d", n)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, _ := rd.snapshot()
		if len(arrivals) != 1 {
			t.Fatalf("the client is answered at the bound, in one piece: %+v", arrivals)
		}
		if corr, whole := frameCorrelation(arrivals[0].data); corr != 1 || !whole {
			t.Fatalf("the answer is the whole response to the request: corr=%d whole=%v", corr, whole)
		}
		if at := arrivals[0].at.Sub(sent); at != bound {
			t.Fatalf("the client was answered %v after sending, want exactly the bound %v", at, bound)
		}
		if got := h.highWatermark(started.BootstrapAddresses); got != 1 {
			t.Fatalf("the request is applied exactly once at its bound: end offset %d", got)
		}
		resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
		if resolved.State != wire.HoldState_HOLD_STATE_RELEASED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
			t.Fatalf("a timed hold ends released by its bound: %v", resolved)
		}
		again := h.mustRelease("s1", "hold")
		if len(again.Holds) != 1 || again.Holds[0].State != wire.HoldState_HOLD_STATE_RELEASED ||
			again.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
			t.Fatalf("a release after the expiry returns the established outcome: %v", again)
		}
		time.Sleep(10 * bound)
		synctest.Wait()
		if n := count(tl.snapshot(), isHoldResolved); n != 1 {
			t.Fatalf("exactly one resolution, got %d", n)
		}
		if got := h.highWatermark(started.BootstrapAddresses); got != 1 {
			t.Fatalf("applied once, still: %d", got)
		}
		if arrivals, _ := rd.snapshot(); len(arrivals) != 1 {
			t.Fatalf("answered once, still: %d pieces", len(arrivals))
		}
	})
}

// An explicit release one nanosecond before the bound wins: the client is answered at once, and the bound passing after it
// changes nothing, records nothing and answers nothing more. Real-TCP twin: TestAnExplicitReleaseBeforeTheBoundWinsAndTheBoundThenDoesNothing.
func TestAnExplicitReleaseOneNanosecondBeforeTheBoundWinsAndTheBoundThenDoesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 500 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(rawProduceFrame(1, "early"))
		tl.await("the hold is established", isApplied)

		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if arrivals, _ := rd.snapshot(); len(arrivals) != 0 {
			t.Fatalf("answered before any release: %+v", arrivals)
		}
		resp := h.mustRelease("s1", "hold")
		if len(resp.Holds) != 1 || resp.Holds[0].Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
			t.Fatalf("the release before the bound is the explicit one: %v", resp)
		}
		synctest.Wait()
		arrivals, _ := rd.snapshot()
		if len(arrivals) != 1 {
			t.Fatalf("answered once by the release: %+v", arrivals)
		}
		if corr, whole := frameCorrelation(arrivals[0].data); corr != 1 || !whole {
			t.Fatalf("the answer is the whole response: corr=%d whole=%v", corr, whole)
		}
		if at := arrivals[0].at.Sub(sent); at != bound-time.Nanosecond {
			t.Fatalf("answered %v after sending, want the instant of the release, one nanosecond before the bound", at)
		}

		time.Sleep(time.Nanosecond) // the bound itself
		synctest.Wait()
		time.Sleep(10 * bound)
		synctest.Wait()
		resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
		if resolved.Cause != wire.HoldCause_HOLD_CAUSE_RELEASE_REQUESTED {
			t.Fatalf("the explicit release decided: %v", resolved)
		}
		if n := count(tl.snapshot(), isHoldResolved); n != 1 {
			t.Fatalf("the bound passing after a release records nothing more, got %d resolutions", n)
		}
		if arrivals, _ := rd.snapshot(); len(arrivals) != 1 {
			t.Fatalf("the bound passing after a release answers nothing more: %d pieces", len(arrivals))
		}
		if got := h.highWatermark(started.BootstrapAddresses); got != 1 {
			t.Fatalf("applied once: %d", got)
		}
	})
}

// A connection lost one nanosecond before the bound discards the request: the bound then releases nothing and the request is
// never applied. Real-TCP twin: TestTheLossOfTheConnectionBeforeTheBoundDiscardsATimedHold, which resets a real socket.
func TestTheLossOfTheConnectionOneNanosecondBeforeTheBoundDiscardsATimedHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 800 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, boundedHold(uint32(bound.Milliseconds()))))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rc.send(rawProduceFrame(1, "lost"))
		tl.await("the hold is established", isApplied)

		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if n := count(tl.snapshot(), isHoldResolved); n != 0 {
			t.Fatalf("resolved before the connection was lost: %d", n)
		}
		lost := time.Now()
		rc.reset()
		synctest.Wait()
		if n := count(tl.snapshot(), isHoldResolved); n != 1 {
			t.Fatalf("the loss is resolved at the instant it happens, one nanosecond before the bound, not left for the bound: %d resolutions", n)
		}
		if time.Since(lost) != 0 {
			t.Fatal("virtual time passed while the loss was being resolved")
		}
		resolved := tl.await("the resolution", isHoldResolved).GetRequestHoldResolved()
		if resolved.State != wire.HoldState_HOLD_STATE_DISCARDED || resolved.Cause != wire.HoldCause_HOLD_CAUSE_CONNECTION_LOST {
			t.Fatalf("the loss came first and discards: %v", resolved)
		}
		time.Sleep(time.Nanosecond) // the bound itself
		synctest.Wait()
		time.Sleep(10 * bound)
		synctest.Wait()
		if n := count(tl.snapshot(), isHoldResolved); n != 1 {
			t.Fatalf("the bound passing after a discard records nothing more, got %d", n)
		}
		if got := h.highWatermark(started.BootstrapAddresses); got != 0 {
			t.Fatalf("a discarded request is never applied: %d", got)
		}
	})
}

// A withheld response with a bound is a bounded latency: the effect is applied at once, the client sees nothing until the bound
// exactly, and then the genuine response, once; ResponseReleased says released by the bound. Real-TCP twin:
// TestATimedWithholdDelaysTheResponseByAtLeastItsBoundOverRealTCP.
func TestATimedWithholdDelaysTheResponseByExactlyItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 600 * time.Millisecond
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("withhold", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, boundedWithhold(uint32(bound.Milliseconds()))))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		sent := time.Now()
		rc.send(rawProduceFrame(1, "latency"))
		tl.await("the response is withheld", isWithheld)
		synctest.Wait()

		if got := h.highWatermark(started.BootstrapAddresses); got != 1 {
			t.Fatalf("the effect is applied while the response is delayed: %d", got)
		}
		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		if arrivals, ended := rd.snapshot(); len(arrivals) != 0 || ended {
			t.Fatalf("a byte of the response arrived one nanosecond before the bound: %+v ended=%v", arrivals, ended)
		}
		if n := count(tl.snapshot(), isReleased); n != 0 {
			t.Fatalf("released one nanosecond before the bound: %d", n)
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		arrivals, _ := rd.snapshot()
		if len(arrivals) != 1 {
			t.Fatalf("the response arrives at the bound, in one piece: %+v", arrivals)
		}
		if corr, whole := frameCorrelation(arrivals[0].data); corr != 1 || !whole {
			t.Fatalf("the genuine whole response: corr=%d whole=%v", corr, whole)
		}
		if at := arrivals[0].at.Sub(sent); at != bound {
			t.Fatalf("the response arrived %v after the request, want exactly %v", at, bound)
		}
		released := tl.await("the release", isReleased).GetResponseReleased()
		if released.State != wire.HoldState_HOLD_STATE_RELEASED || released.Cause != wire.HoldCause_HOLD_CAUSE_BOUND_EXPIRED {
			t.Fatalf("the response is released by the bound: %v", released)
		}
		time.Sleep(10 * bound)
		synctest.Wait()
		if n := count(tl.snapshot(), isReleased); n != 1 {
			t.Fatalf("one release, got %d", n)
		}
		if arrivals, _ := rd.snapshot(); len(arrivals) != 1 {
			t.Fatalf("the response is delivered once: %d pieces", len(arrivals))
		}
		if got := h.highWatermark(started.BootstrapAddresses); got != 1 {
			t.Fatalf("the effect is applied once: %d", got)
		}
	})
}
