// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package hold_test

import (
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
)

// Retention across a peer close (ADR-0015 amendment): a retained response has no loss signal, a released one is recorded only
// once its write attempt has ended (with the delivery), a release returns after that record, and the limits are refused naming them.

func beginRetained(t *testing.T, r *hold.Registry, rule, request string, size int) *hold.Hold {
	t.Helper()
	gen := arm(r, rule)
	h, err := r.BeginRetained(rule, gen, request, "conn-1", size)
	if err != nil {
		t.Fatal(err)
	}
	h.Establish(9)
	return h
}

func TestAReleasedRetainedResponseIsRecordedOnlyWhenItsWriteAttemptHasEndedAndTheReleaseWaitsForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var recorded []*hold.Delivery
		r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) {
			mu.Lock()
			defer mu.Unlock()
			recorded = append(recorded, h.Delivery())
		})
		h := beginRetained(t, r, "rule", "req-1", 100)

		released := make(chan []hold.Resolved, 1)
		go func() {
			res, err := r.Release("rule")
			if err != nil {
				t.Error(err)
			}
			released <- res
		}()
		<-h.Decided()   // the release decided the hold
		synctest.Wait() // the release is parked on the record, which waits for the write attempt
		select {
		case <-released:
			t.Fatal("the release returned before the write attempt ended")
		default:
		}
		mu.Lock()
		if len(recorded) != 0 {
			t.Fatalf("nothing is recorded before the attempt ended: %v", recorded)
		}
		mu.Unlock()

		h.Complete(hold.Delivery{Outcome: hold.DeliveryWritten, Attempt: hold.AttemptAccepted})

		got := <-released
		if len(got) != 1 || got[0].Delivery == nil || got[0].Delivery.Outcome != hold.DeliveryWritten {
			t.Fatalf("the release answers with the delivery: %+v", got)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(recorded) != 1 || recorded[0] == nil || recorded[0].Outcome != hold.DeliveryWritten {
			t.Fatalf("recorded once, with the delivery: %v", recorded)
		}
		h.Complete(hold.Delivery{Outcome: hold.DeliveryWriteFailed}) // a second completion changes nothing
		if again, _ := r.Release("rule"); again[0].Delivery.Outcome != hold.DeliveryWritten || len(recorded) != 1 {
			t.Fatalf("a repeated release returns the established delivery: %+v", again)
		}
	})
}

func TestADiscardedRetainedResponseHasNoDeliveryAndNeverWaitsForAWrite(t *testing.T) {
	var recorded int
	r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) { recorded++ })
	h := beginRetained(t, r, "rule", "req-1", 100)

	res, won := h.Resolve(hold.Discarded, hold.CauseRetentionExpired)

	if !won || res.State != hold.Discarded || res.Cause != hold.CauseRetentionExpired || h.Delivery() != nil || recorded != 1 {
		t.Fatalf("a bound that expired discards at once: %+v %v %d", res, won, recorded)
	}
	h.Complete(hold.Delivery{Outcome: hold.DeliveryWritten}) // never a delivery for a discard
	if h.Delivery() != nil {
		t.Fatal("a discarded hold has no delivery")
	}
	after, _ := r.Release("rule")
	if after[0].Resolution.State != hold.Discarded || after[0].Delivery != nil {
		t.Fatalf("a release after the discard returns the discard: %+v", after)
	}
}

func TestADiscardAllReachesARetainedResponseAndReleasesItsCapacity(t *testing.T) {
	r := newRegistry(t, nil)
	h := beginRetained(t, r, "rule", "req-1", 100)
	if r.RetainedOutstanding() != 1 {
		t.Fatalf("one retained: %d", r.RetainedOutstanding())
	}

	r.DiscardAll(hold.CauseSessionClosed)

	if res, ok := h.Current(); !ok || res.Cause != hold.CauseSessionClosed {
		t.Fatalf("the session close discards it: %+v", res)
	}
	if r.RetainedOutstanding() != 0 {
		t.Fatalf("a resolved retention frees its place: %d", r.RetainedOutstanding())
	}
}

func TestRetentionPastTheCountOrTheByteLimitIsRefusedNamingTheLimit(t *testing.T) {
	r := newRegistry(t, nil)
	for i := 0; i < hold.MaxRetained; i++ {
		beginRetained(t, r, "rule", "req", 1)
	}
	if _, err := r.BeginRetained("rule", 1, "one-too-many", "conn-1", 1); !errors.Is(err, hold.ErrRetentionLimit) {
		t.Fatalf("the 65th retained response is refused: %v", err)
	}
	r = newRegistry(t, nil)
	if _, err := r.BeginRetained("rule", 1, "huge", "conn-1", hold.MaxRetainedBytes+1); !errors.Is(err, hold.ErrRetentionLimit) {
		t.Fatalf("a response past the byte limit is refused: %v", err)
	}
	if r.RetainedOutstanding() != 0 {
		t.Fatalf("a refused retention reserves nothing: %d", r.RetainedOutstanding())
	}
}
