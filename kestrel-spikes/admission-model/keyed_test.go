// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package admission

import (
	"math/rand"
	"testing"
)

// The keyed (public) contract: three idempotency keys, four requests (two different commands on one
// resource, one on another, one on both), a cap of two records per session (so the cap is reached and
// refusal-not-eviction is exercised), a session end and one host crash.
var kbounds = KBounds{Keys: 3, Intents: 4, Cap: 2, MaxCrashes: 1}

func TestKeyedCorrectHostIsSafeOverTheWholeBoundedSpace(t *testing.T) {
	v, sched, n := ExploreK(KCorrect, kbounds, maxStates)
	t.Logf("explored %d states", n)
	if v != "" {
		t.Fatalf("violation: %s\nschedule: %v", v, sched)
	}
	if n >= maxStates {
		t.Fatalf("state bound reached (%d): not exhaustive", n)
	}
}

func TestKeyedEveryMutantIsCaught(t *testing.T) {
	for _, m := range []KMutant{KEvictOnCap, KKeyReuseAccepted, KReleaseOnUncertain, KNonAtomic, KExecuteAfterEnd,
		KRefusalSideEffect, KPartialLock, KLockPerIntent, KReportUncertainAsSuccess, KNoInstanceCheck, KCloseCountsAgainstCap, KCloseKeyReuse} {
		t.Run(m.String(), func(t *testing.T) {
			v, sched, n := ExploreK(m, kbounds, maxStates)
			if v == "" {
				t.Fatalf("%s was not caught after %d states", m, n)
			}
			t.Logf("%s caught: %s (schedule length %d)", m, v, len(sched))
		})
	}
}

func TestKeyedCorrectHostIsSafeUnderLongRandomSchedules(t *testing.T) {
	big := KBounds{Keys: 8, Intents: 4, Cap: 5, MaxCrashes: 3}
	for seed := int64(1); seed <= 1000; seed++ {
		rng := rand.New(rand.NewSource(seed))
		w := NewKWorld(KCorrect, big)
		var trace []string
		for step := 0; step < 120; step++ {
			acts := w.Actions()
			a := acts[rng.Intn(len(acts))]
			trace = append(trace, a.Name)
			if v := w.Step(a); v != "" {
				t.Fatalf("seed %d: %s\nschedule: %v", seed, v, trace)
			}
		}
	}
}

// What a consumer experiences, with no streams, sequences or epochs: retry with the same key and
// request and get the same answer; reuse a key for something else and be refused; never be told an
// uncertain effect succeeded; at the cap be refused, not silently re-executable.
func TestKeyedConsumerExperience(t *testing.T) {
	w := NewKWorld(KCorrect, kbounds)
	r := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0})
	if !r.Admitted {
		t.Fatalf("first use of a key is admitted: %+v", r)
	}
	// duplicate (a retry after a lost acknowledgment, or a late duplicate): the same record, no second execution
	d := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0})
	if d.Refused || d.Admitted || d.Rec != r.Rec {
		t.Fatalf("a retry must return the recorded operation: %+v", d)
	}
	// key reuse with a different request is refused
	if x := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 1}); !x.Refused || x.Reason != "key-reused-with-different-request" {
		t.Fatalf("key reuse must be refused: %+v", x)
	}
	// another command on the same resource is busy while the first is unsettled; an uncertain outcome keeps it so
	if x := w.Deliver(KMsg{Instance: 1, Key: 2, Intent: 1}); !x.Refused || x.Reason != "busy" {
		t.Fatalf("a conflicting command must be refused busy: %+v", x)
	}
	w.Complete(0, OutUncertainApplied)
	if x := w.Deliver(KMsg{Instance: 1, Key: 2, Intent: 1}); !x.Refused || x.Reason != "busy" {
		t.Fatalf("an unresolved operation keeps its resource locked: %+v", x)
	}
	if st := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0}); st.Success {
		t.Fatalf("an unresolved operation must not be reported as success: %+v", st)
	}
	w.Resolve(0)
	if x := w.Deliver(KMsg{Instance: 1, Key: 2, Intent: 1}); !x.Admitted {
		t.Fatalf("after resolution the resource is free: %+v", x)
	}
	// the cap is reached (two records): a third key is refused, and the first key is still recognised
	if x := w.Deliver(KMsg{Instance: 1, Key: 3, Intent: 2}); !x.Refused || x.Reason != "resource-exhausted" {
		t.Fatalf("at the cap a new key is refused, never admitted by evicting: %+v", x)
	}
	if x := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0}); x.Refused || x.Admitted {
		t.Fatalf("the first key's record is still there: %+v", x)
	}
}

// At the cap, termination still works: the close draws on a reserved lifecycle slot, earlier keys stay
// answered, new mutations are refused (the session has ended), and a second close returns the
// established state without needing a record.
func TestKeyedTerminationIsAvailableAtTheCap(t *testing.T) {
	w := NewKWorld(KCorrect, kbounds)
	w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0})
	w.Complete(0, OutOK)
	w.Deliver(KMsg{Instance: 1, Key: 2, Intent: 2})
	if x := w.Deliver(KMsg{Instance: 1, Key: 3, Intent: 1}); !x.Refused || x.Reason != "resource-exhausted" {
		t.Fatalf("the cap must be reached: %+v", x)
	}
	c := w.Deliver(KMsg{Instance: 1, Key: 101, Close: true})
	if c.Refused || !c.Admitted {
		t.Fatalf("a session at its cap must still be closable: %+v", c)
	}
	if x := w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0}); x.Refused || x.Admitted {
		t.Fatalf("earlier operations remain reconcilable after the close: %+v", x)
	}
	if x := w.Deliver(KMsg{Instance: 1, Key: 9, Intent: 0}); !x.Refused {
		t.Fatalf("no new mutation may run after the close: %+v", x)
	}
	if x := w.Deliver(KMsg{Instance: 1, Key: 102, Close: true}); x.Refused || !x.Settled {
		t.Fatalf("a repeated close returns the established state: %+v", x)
	}
}

// The acceptance suite's small caps (1 and 2): no existing record is evicted and a refused new operation
// never executes, whatever the cap.
func TestKeyedSmallCapsNeverEvictOrExecuteRefusedOperations(t *testing.T) {
	for _, c := range []int{1, 2} {
		b := KBounds{Keys: 3, Intents: 4, Cap: c, MaxCrashes: 1}
		if v, sched, n := ExploreK(KCorrect, b, maxStates); v != "" {
			t.Fatalf("cap %d: %s\nschedule %v", c, v, sched)
		} else {
			t.Logf("cap %d: %d states, no violation", c, n)
		}
		if v, _, _ := ExploreK(KEvictOnCap, b, maxStates); v == "" {
			t.Fatalf("cap %d: the evicting host was not caught", c)
		}
	}
}

// The reproduction from the review: a close that reuses the key of a completed ordinary mutation must be
// refused, must not be answered with the mutation's record, and must not end the session; a mutation
// that reuses a close's key is refused too.
func TestKeyedCloseCannotReuseAnOrdinaryMutationsKey(t *testing.T) {
	w := NewKWorld(KCorrect, kbounds)
	w.Deliver(KMsg{Instance: 1, Key: 1, Intent: 0})
	w.Complete(0, OutOK)
	x := w.Deliver(KMsg{Instance: 1, Key: 1, Close: true})
	if !x.Refused || x.Reason != "key-reused-with-different-request" {
		t.Fatalf("a close reusing a mutation's key must be refused: %+v", x)
	}
	if w.Ended {
		t.Fatalf("a refused close must not end the session")
	}
	// the session is still open, and a genuine close under its own key works
	if c := w.Deliver(KMsg{Instance: 1, Key: 101, Close: true}); !c.Admitted || !w.Ended {
		t.Fatalf("a close under its own key must end the session: %+v", c)
	}
	// a mutation reusing the close's key is refused
	if m := w.Deliver(KMsg{Instance: 1, Key: 101, Intent: 0}); !m.Refused {
		t.Fatalf("a mutation reusing a close's key must be refused: %+v", m)
	}
}
