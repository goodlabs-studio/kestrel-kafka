package admission

import (
	"math/rand"
	"testing"
)

// The bounded space: two streams, two sequence numbers, two epochs and two conflict boundaries (the crash
// space is a separate, one-stream bound). Every reachable state is explored, with every adversarial delivery (duplicates, stale
// epochs, successors sent while the predecessor is pending, commands for a previous host instance).
var bounds = Bounds{MaxStreams: 2, MaxSeq: 3, MaxEpoch: 3, Intents: 3, MaxCrashes: 0}

// The crash space: one stream, one host crash, so a command for a previous instance and the loss of
// KESTREL-owned state are explored exhaustively too.
var crashBounds = Bounds{MaxStreams: 1, MaxSeq: 3, MaxEpoch: 2, Intents: 2, MaxCrashes: 2}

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
		ReleaseLockOnUncertain, ReportUncertainAsSuccess, NoInstanceCheck, IgnoreEpochFence} {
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

// Deeper, random schedules: more sequence numbers, epochs, streams and crashes than the exhaustive
// bound allows. Seeded, so a failure reproduces.
func TestCorrectHostIsSafeUnderLongRandomSchedules(t *testing.T) {
	big := Bounds{MaxStreams: 3, MaxSeq: 6, MaxEpoch: 4, Intents: 3, MaxCrashes: 3}
	for seed := int64(1); seed <= 1000; seed++ {
		rng := rand.New(rand.NewSource(seed))
		w := NewWorld(Correct, big)
		var trace []string
		for step := 0; step < 120; step++ {
			acts := w.Actions()
			// favour state-changing steps so schedules go deep
			a := acts[rng.Intn(len(acts))]
			r := a.Apply(w)
			trace = append(trace, a.Name)
			if v := w.Check(r); v != "" {
				t.Fatalf("seed %d: %s\nschedule: %v", seed, v, trace)
			}
		}
	}
}

// The scripted example from the review: n+1 arrives while n is still pending.
func TestSuccessorIsRefusedWhileThePredecessorIsPending(t *testing.T) {
	w := NewWorld(Correct, bounds)
	w.Register()
	r1 := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 1, Intent: 0})
	if !r1.Admitted {
		t.Fatalf("first command must be admitted: %+v", r1)
	}
	r2 := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 1, Seq: 2, Intent: 0})
	if !r2.Refused || r2.Reason != RefPredUnsettled {
		t.Fatalf("successor must be refused while pending, got %+v", r2)
	}
	// an epoch bump does not make it admissible: the pending operation is preserved
	w.Reregister(1)
	r3 := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, Intent: 0})
	if !r3.Refused || r3.Reason != RefPredUnsettled {
		t.Fatalf("a new epoch must not bypass a pending operation, got %+v", r3)
	}
	// uncertain is not settled: the successor stays refused until the effect is established
	w.Complete(0, OutUncertainApplied)
	r4 := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, Intent: 0})
	if !r4.Refused || r4.Reason != RefPredUnsettled {
		t.Fatalf("an unresolved outcome must not settle the predecessor, got %+v", r4)
	}
	w.Resolve(0)
	r5 := w.Deliver(Msg{Instance: 1, Stream: 1, Epoch: 2, Seq: 2, Intent: 0})
	if !r5.Admitted {
		t.Fatalf("after resolution the successor is admitted, got %+v", r5)
	}
}
