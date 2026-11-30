// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package hold

import (
	"testing"
	"time"
)

// Deliberately pause the sweep after publishing closure and before reaching the second hold.
func TestPublishedClosureOwnsEveryPendingResolution(t *testing.T) {
	for _, cause := range []Cause{CauseConnectionLost, CauseRetentionExpired, CauseRelease, CauseBoundExpired} {
		t.Run(string(cause), func(t *testing.T) {
			entered, proceed, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			r := NewRegistry(func(h *Hold, _ Resolution) {
				if h.Request() == "first" {
					close(entered)
					<-proceed
				}
			})
			first := r.Begin("rule", 1, "first", "c1", KindRequest)
			first.Establish(1)
			second := r.Begin("rule", 1, "second", "c2", KindResponse)
			second.Establish(2)
			go func() { r.DiscardAll(CauseSessionClosed); close(finished) }()
			defer func() {
				close(proceed)
				select {
				case <-finished:
				case <-time.After(5 * time.Second):
					t.Error("close sweep stuck")
				}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("sweep did not reach first hold")
			}
			state := Discarded
			if cause == CauseRelease || cause == CauseBoundExpired {
				state = Released
			}
			got, won := second.Resolve(state, cause)
			if !won || got != (Resolution{State: Discarded, Cause: CauseSessionClosed}) {
				t.Fatalf("pending hold after published shutdown: %+v, won=%v", got, won)
			}
		})
	}
}
