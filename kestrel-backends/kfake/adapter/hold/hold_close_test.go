// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package hold_test

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
)

// The late-close condition of ADR-0015 section 3a: a release that finds the session already closed is a discard
// (session closed), decided at the resolution itself and never deferred to the announcement of the hold.

var sessionClosed = hold.Resolution{State: hold.Discarded, Cause: hold.CauseSessionClosed}

// Given a closed registry and a hold begun on it (either kind, with or without a live loss signal), when a release
// runs before the hold is established, then it decides discarded (session closed), the establishment changes
// nothing and exactly one resolution is recorded.
func TestAReleaseThatFindsTheSessionClosedIsADiscardEvenBeforeTheHoldIsEstablished(t *testing.T) {
	for _, kind := range []hold.Kind{hold.KindRequest, hold.KindResponse} {
		for _, withLoss := range []bool{false, true} {
			t.Run(fmt.Sprintf("kind%d/loss=%v", kind, withLoss), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var mu sync.Mutex
					var resolutions []hold.Resolution
					r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) {
						mu.Lock()
						defer mu.Unlock()
						resolutions = append(resolutions, res)
					})
					gen := arm(r, "rule")
					r.DiscardAll(hold.CauseSessionClosed)
					var lost chan struct{}
					if withLoss {
						lost = make(chan struct{}) // a live connection: never lost
					}
					var signal <-chan struct{}
					if lost != nil {
						signal = lost
					}
					h := r.BeginLost("rule", gen, "req-1", "conn-1", kind, signal)

					released := make(chan []hold.Resolved, 1)
					go func() {
						out, err := r.Release("rule")
						if err != nil {
							t.Error(err)
						}
						released <- out
					}()
					// The release decides before the hold is established: the decision is the compare-and-set, the
					// record waits for the establishment. Once every goroutine of the bubble is blocked, the release is
					// parked on the establishment, so what has been decided by then was decided before it.
					synctest.Wait()
					res, decided := h.Current()
					if !decided {
						t.Fatal("the release never decided")
					}
					if res != sessionClosed {
						t.Fatalf("a release that found the session closed decided %v, want %v", res, sessionClosed)
					}
					select {
					case <-released:
						t.Fatal("the release returned before the hold was established")
					default:
					}
					h.Establish(1)
					if out := <-released; len(out) != 1 || out[0].Resolution != sessionClosed {
						t.Fatalf("the release reported %+v, want %v", out, sessionClosed)
					}
					if res, _ := h.Current(); res != sessionClosed {
						t.Fatalf("the hold was %v", res)
					}
					mu.Lock()
					defer mu.Unlock()
					if len(resolutions) != 1 || resolutions[0] != sessionClosed {
						t.Fatalf("exactly one resolution, the discard, recorded: %v", resolutions)
					}
				})
			})
		}
	}
}

// Raced: a release against the beginning and the announcement of a hold on an already closed registry never wins,
// for both kinds.
func TestAReleaseNeverWinsAgainstASessionCloseThatPrecededTheHold(t *testing.T) {
	for i := 0; i < 2000; i++ {
		kind := hold.KindRequest
		if i%2 == 1 {
			kind = hold.KindResponse
		}
		r := newRegistry(t, nil)
		gen := arm(r, "rule")
		r.DiscardAll(hold.CauseSessionClosed)
		var out []hold.Resolved
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var err error
				if out, err = r.Release("rule"); err == nil {
					return
				}
			}
		}()
		h := r.BeginLost("rule", gen, "req-1", "conn-1", kind, make(chan struct{}))
		h.Establish(1)
		wg.Wait()
		if res, _ := h.Current(); res != sessionClosed || out[0].Resolution != sessionClosed {
			t.Fatalf("iteration %d: a hold begun after the close was %v (release reported %v)", i, res, out[0].Resolution)
		}
	}
}

// A release that precedes the close wins, and the close then changes nothing.
func TestAReleaseBeforeTheSessionCloseStillWins(t *testing.T) {
	r := newRegistry(t, nil)
	h := begin(t, r, "rule", "req-1")
	out, err := r.Release("rule")
	if err != nil || out[0].Resolution.State != hold.Released {
		t.Fatalf("%+v %v", out, err)
	}
	r.DiscardAll(hold.CauseSessionClosed)
	if res, _ := h.Current(); res != (hold.Resolution{State: hold.Released, Cause: hold.CauseRelease}) {
		t.Fatalf("a close after the release changed it: %v", res)
	}
}
