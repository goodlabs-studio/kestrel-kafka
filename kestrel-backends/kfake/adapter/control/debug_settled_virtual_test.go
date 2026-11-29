// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

func debugGet(h *harness, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.srv.DebugHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// The settled query is a drain of responses that have reached a client, not a wait for everything in flight. A response that is held
// has not reached its client, so an unrelated held response must not hold the query up or make it fail, while the response of
// another request on another connection, which has been given to its client, is recorded by the time the query answers.
func TestSettledIsNotHeldUpByAnUnrelatedHeldResponseAndCoversTheOneAlreadyDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newVirtualHarness(t, control.Options{})
		started := h.start("s1", vspec(1))
		// Only the first produce is held (occurrence 1, for a minute); the second is answered by the backend.
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_SEND, boundedWithhold(60_000)))
		tl := h.follow("s1")

		held := h.dialRaw(started.BootstrapAddresses[0])
		heldReader := readAll(held.conn)
		held.send(rawProduceFrame(1, "held"))
		tl.await("the hold is established", isApplied)
		synctest.Wait()

		other := h.dialRaw(started.BootstrapAddresses[0])
		otherReader := readAll(other.conn)
		other.send(rawProduceFrame(1, "delivered"))
		synctest.Wait()
		if arrivals, _ := otherReader.snapshot(); len(arrivals) != 1 {
			t.Fatalf("the unheld request is answered: %+v", arrivals)
		}
		if arrivals, _ := heldReader.snapshot(); len(arrivals) != 0 {
			t.Fatalf("the held response reached its client: %+v", arrivals)
		}

		started1 := time.Now()
		rec := debugGet(h, "/sessions/s1/settled")
		if rec.Code != http.StatusOK {
			t.Fatalf("settled with an unrelated held response = %d %q; a held response has not reached a client and is not waited for",
				rec.Code, rec.Body.String())
		}
		if waited := time.Since(started1); waited != 0 {
			t.Fatalf("settled waited %v of virtual time for something that is not in flight", waited)
		}
		latest := debugGet(h, "/sessions/s1/latest")
		if latest.Code != http.StatusOK || strings.TrimSpace(latest.Body.String()) != strings.TrimSpace(rec.Body.String()) {
			t.Fatalf("with nothing in flight latest %q and settled %q agree", latest.Body.String(), rec.Body.String())
		}
		got := tl.snapshot()
		var last int64
		for _, ev := range got {
			last = int64(ev.GetSequence())
		}
		if strings.TrimSpace(rec.Body.String()) != strconv.FormatInt(last, 10) {
			t.Fatalf("settled %q is the last recorded sequence %d, which includes the delivered response's record", rec.Body.String(), last)
		}
		h.mustRelease("s1", "hold")
		synctest.Wait()
	})
}
