// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"testing"
	"testing/synctest"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
)

// The wire-level negatives of the explicit-release workflows, at the client's socket. A recorded ResponseWritten after a recorded
// release says when the backend claims to have written; these say that no byte reached the client before the release, whatever was
// recorded: in a bubble, once every goroutine is blocked nothing can still be on its way, so the empty socket is concluded, not
// waited for. Real-TCP twins of the same workflows (TestAHeldProduceIsNotAppliedUntilReleased…, TestAWithheldResponseIsNotSeen…)
// keep the ordering of the trace; they cannot conclude a silence on a real socket and no longer pretend to.

func firstResponseBytes(t *testing.T, rd *reader) int {
	t.Helper()
	arrivals, _ := rd.snapshot()
	n := 0
	for _, a := range arrivals {
		n += len(a.data)
	}
	return n
}

func TestAnExplicitlyHeldRequestSendsItsClientNothingUntilItIsReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		rc.send(rawProduceFrame(1, "held"))
		tl.await("the hold is established", isApplied)
		synctest.Wait()
		if n := firstResponseBytes(t, rd); n != 0 {
			t.Fatalf("%d bytes reached the client of a held request before the release", n)
		}

		h.mustRelease("s1", "hold")
		synctest.Wait()
		if n := firstResponseBytes(t, rd); n == 0 {
			t.Fatal("the released request was never answered")
		}
	})
}

func TestAnExplicitlyWithheldResponseSendsItsClientNothingUntilItIsReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		h.arm("s1", produceRule("withhold", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, withholdResponseAction()))
		tl := h.follow("s1")
		rc := h.dialRaw(started.BootstrapAddresses[0])
		rd := readAll(rc.conn)
		rc.send(rawProduceFrame(1, "withheld"))
		tl.await("the response is withheld", isWithheld)
		synctest.Wait()
		if n := firstResponseBytes(t, rd); n != 0 {
			t.Fatalf("%d bytes of a withheld response reached the client before the release", n)
		}

		h.mustRelease("s1", "withhold")
		synctest.Wait()
		if n := firstResponseBytes(t, rd); n == 0 {
			t.Fatal("the released response never reached the client")
		}
	})
}
