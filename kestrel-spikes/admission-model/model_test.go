// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package admission

import (
	"math/rand"
	"testing"
)

// The bounded space: two streams, up to three sequence numbers and epochs, two operation identities,
// four intents (two different commands on one resource, one on another, one touching both) and two
// conflict boundaries. Every reachable state is explored, with every adversarial delivery
// (duplicates, stale epochs, successors sent while the predecessor is pending, retries under another
// operation identity or other arguments, commands for a previous host instance).
var bounds = Bounds{MaxStreams: 2, MaxSeq: 2, MaxEpoch: 2, Intents: 4, OpIDs: 2, Boundaries: 2, MaxCrashes: 0}

// The crash space: one stream, a bound of two host crashes, so a command for a previous instance and
// the loss of KESTREL-owned state are explored exhaustively too.
var crashBounds = Bounds{MaxStreams: 1, MaxSeq: 3, MaxEpoch: 2, Intents: 2, OpIDs: 2, Boundaries: 2, MaxCrashes: 2}

const maxStates = 1_500_000

func TestCorrectHostIsSafeOverTheWholeBoundedSpace(t *testing.T) {
	v, sched, n := Explore(Correct, bounds, maxStates)
	t.Logf("explored %d states", n)
	if v != "" {
		t.Fatalf("violation: %s\nschedule: %v", v, sched)
	}
	if n >= maxStates {
		t.Fatalf("state bound reached (%d): the exploration is not exhaustive; raise maxStates or shrink the bounds", n)
	}
}

func TestCorrectHostIsSafeAcrossAHostCrash(t *testing.T) {
	v, sched, n := Explore(Correct, crashBounds, maxStates)
	t.Logf("explored %d states", n)
	if v != "" {
		t.Fatalf("violation: %s\nschedule: %v", v, sched)
	}
	if n >= maxStates {
		t.Fatalf("state bound reached (%d): not exhaustive", n)
	}
}

// Each deliberately flawed host must be caught: otherwise the properties have no teeth.
func TestEveryMutantIsCaught(t *testing.T) {
	for _, m := range []Mutant{AdmitWhilePending, NonAtomicAdmission, EvictOnRetire, ResurrectStream,
		ReleaseLockOnUncertain, ReportUncertainAsSuccess, NoInstanceCheck, IgnoreEpochFence,
		RetryIgnoresIntent, RetryIgnoresOpID, LockPerIntent, PartialLock, RefusalHasSideEffect} {
		t.Run(m.String(), func(t *testing.T) {
			b := bounds
			if m == NoInstanceCheck {
				b = crashBounds
			}
			v, sched, n := Explore(m, b, maxStates)
			if v == "" {
				t.Fatalf("%s was not caught after %d states", m, n)
			}
			t.Logf("%s caught: %s (schedule length %d)", m, v, len(sched))
		})
	}
}

// Deeper, random schedules: more sequence numbers, epochs, streams, identities and crashes than the
// exhaustive bound allows. Seeded, so a failure reproduces.
func TestCorrectHostIsSafeUnderLongRandomSchedules(t *testing.T) {
	big := Bounds{MaxStreams: 3, MaxSeq: 6, MaxEpoch: 4, Intents: 4, OpIDs: 3, Boundaries: 2, MaxCrashes: 3}
	for seed := int64(1); seed <= 1000; seed++ {
		rng := rand.New(rand.NewSource(seed))
		w := NewWorld(Correct, big)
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

func admitted(t *testing.T, r Reply) {
	t.Helper()
	if !r.Admitted {
		t.Fatalf("expected the command to be admitted, got %+v", r)
	}
}

func refused(t *testing.T, r Reply, why Reason) {
	t.Helper()
	if !r.Refused || r.Reason != why {
		t.Fatalf("expected refusal %q, got %+v", why, r)
	}
}

// The scripted race from the design review: n+1 arrives while n is still pending.
func TestSuccessorIsRefusedWhileThePredecessorIsPending(t *testing.T) {
	w := NewWorld(Correct, bounds)
	w.Register()
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 1, Intent: 0}))
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 2, OpID: 2, Intent: 0}), RefPredUnsettled)
	// an epoch bump does not make it admissible: the pending operation is preserved
	w.Reregister(1)
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, OpID: 2, Intent: 0}), RefPredUnsettled)
	// uncertain is not settled: the successor stays refused until the effect is established
	w.Complete(0, OutUncertainApplied)
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, OpID: 2, Intent: 0}), RefPredUnsettled)
	w.Resolve(0)
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, OpID: 2, Intent: 0}))
}

// Different commands on the same resource conflict, although their intents and operation identities
// differ; commands on independent resources proceed together; a multi-resource command conflicts with
// either of its resources and takes all of its locks or none.
func TestDifferentIntentsOnOneBoundaryConflictAndIndependentOnesDoNot(t *testing.T) {
	w := NewWorld(Correct, bounds)
	w.Register()
	w.Register()
	// stream 1: intent 0 (resource A, say "delete the topic")
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 1, Intent: 0}))
	// stream 2: intent 1 is a DIFFERENT command with a different identity on the SAME resource
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 2, Epoch: 1, Seq: 1, OpID: 2, Intent: 1}), RefBusy)
	// stream 2: intent 2 is on an independent resource, so it proceeds concurrently
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 2, Epoch: 1, Seq: 1, OpID: 2, Intent: 2}))
	// a third command touching both resources cannot start while either is held; settle both first
	w.Register()
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 3, Epoch: 1, Seq: 1, OpID: 1, Intent: 3}), RefBusy)
	w.Complete(0, OutOK) // stream 1 settles, resource A is free; resource B is still held by stream 2
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 3, Epoch: 1, Seq: 1, OpID: 1, Intent: 3}), RefBusy)
	w.Complete(1, OutOK)
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 3, Epoch: 1, Seq: 1, OpID: 1, Intent: 3}))
}

// A retry is recognised by operation identity AND intent together.
func TestMismatchedRetryIdentitiesAreRefused(t *testing.T) {
	w := NewWorld(Correct, bounds)
	w.Register()
	admitted(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 1, Intent: 0}))
	// the genuine retry returns the recorded state
	r := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 1, Intent: 0})
	if r.Refused || r.Admitted || r.Op == nil {
		t.Fatalf("a genuine retry must return the record, got %+v", r)
	}
	// the same sequence with a different operation identity is refused
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 2, Intent: 0}), RefConflict)
	// the same operation identity with different arguments (a different intent, even on the same resource) is refused
	refused(t, w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, OpID: 1, Intent: 1}), RefConflict)
}
