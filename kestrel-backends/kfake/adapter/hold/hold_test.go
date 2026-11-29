// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package hold_test

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
)

// The resolution contract of ADR-0015 section 3a, as a pure state machine with no Kafka and no kfake in it:
// a hold moves from held to exactly one terminal state by one atomic step, its racers are explicit release,
// connection loss and session close, the loser learns the winner, and the record of the resolution exists
// before anything that waits on the hold wakes.

func newRegistry(t *testing.T, onResolved func(*hold.Hold, hold.Resolution)) *hold.Registry {
	t.Helper()
	return hold.NewRegistry(onResolved)
}

// arm takes the next arming of rule, as the session does when a rule is armed.
func arm(r *hold.Registry, rule string) uint64 {
	gen := r.NextGeneration(rule)
	r.Armed(rule, gen)
	return gen
}

// begin holds request under the latest arming of rule, arming it first if it never was.
func begin(t *testing.T, r *hold.Registry, rule, request string) *hold.Hold {
	t.Helper()
	gen := r.NextGeneration(rule) - 1
	if gen == 0 {
		gen = arm(r, rule)
	}
	h := r.Begin(rule, gen, request, "conn-1", hold.KindRequest)
	h.Establish(7)
	return h
}

// Given a held request, when it is released twice, then the first release wins, the second returns the
// established result and exactly one resolution was recorded (acceptance scenario 1).
func TestARepeatedReleaseReturnsTheEstablishedResultAndRecordsOnce(t *testing.T) {
	var recorded atomic.Int32
	r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) { recorded.Add(1) })
	h := begin(t, r, "rule", "req-1")

	first, err := r.Release("rule")
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.Release("rule")
	if err != nil {
		t.Fatal(err)
	}
	want := hold.Resolution{State: hold.Released, Cause: hold.CauseRelease}
	if len(first) != 1 || first[0].Resolution != want || len(second) != 1 || second[0].Resolution != want {
		t.Fatalf("both releases return %v, got %v then %v", want, first, second)
	}
	if first[0].Hold != h || second[0].Hold != h {
		t.Fatal("the release names the hold it resolved")
	}
	if got := recorded.Load(); got != 1 {
		t.Fatalf("exactly one resolution is recorded, got %d", got)
	}
}

// Given a hold whose connection was lost, when it is released afterwards, then the release returns the discard and
// processes nothing: a hold never turns into an applied effect after a discard (scenario 2).
func TestAReleaseAfterADiscardReturnsTheDiscardAndNeverTurnsItIntoARelease(t *testing.T) {
	r := newRegistry(t, nil)
	h := begin(t, r, "rule", "req-1")

	if res, won := h.Resolve(hold.Discarded, hold.CauseConnectionLost); !won || res.State != hold.Discarded {
		t.Fatalf("the loss wins against nothing: %v %v", res, won)
	}
	released, err := r.Release("rule")
	if err != nil {
		t.Fatal(err)
	}
	want := hold.Resolution{State: hold.Discarded, Cause: hold.CauseConnectionLost}
	if released[0].Resolution != want {
		t.Fatalf("the release returns the discard %v, got %v", want, released[0].Resolution)
	}
	if res, won := h.Resolve(hold.Released, hold.CauseRelease); won || res != want {
		t.Fatalf("a late release loses and learns %v, got %v %v", want, res, won)
	}
}

// Given many holds raced by an explicit release, a connection loss and a session close, then every hold has
// exactly one resolution, every racer returns that resolution, and it agrees with what was recorded
// (scenario 3).
func TestEveryHoldRacedByReleaseLossAndCloseHasExactlyOneResolution(t *testing.T) {
	const rounds = 400
	var mu sync.Mutex
	recorded := map[*hold.Hold][]hold.Resolution{}
	r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) {
		mu.Lock()
		recorded[h] = append(recorded[h], res)
		mu.Unlock()
	})
	for i := 0; i < rounds; i++ {
		h := r.Begin(fmt.Sprintf("rule-%d", i), 1, "req", "conn-1", hold.KindRequest)
		h.Establish(1)
		start := make(chan struct{})
		var wg sync.WaitGroup
		results := make([]hold.Resolution, 3)
		for n, race := range []func() hold.Resolution{
			func() hold.Resolution { res, _ := h.Resolve(hold.Released, hold.CauseRelease); return res },
			func() hold.Resolution { res, _ := h.Resolve(hold.Discarded, hold.CauseConnectionLost); return res },
			func() hold.Resolution { res, _ := h.Resolve(hold.Discarded, hold.CauseSessionClosed); return res },
		} {
			wg.Add(1)
			go func() { defer wg.Done(); <-start; results[n] = race() }()
		}
		close(start)
		wg.Wait()
		mu.Lock()
		got := recorded[h]
		mu.Unlock()
		if len(got) != 1 {
			t.Fatalf("round %d: %d resolutions were recorded, want exactly one", i, len(got))
		}
		for n, res := range results {
			if res != got[0] {
				t.Fatalf("round %d: racer %d returned %v, but %v was recorded", i, n, res, got[0])
			}
		}
	}
}

// The record of a resolution exists before anything waiting on the hold wakes: a released request is only
// processed after RequestHoldResolved, so its response can never precede it.
func TestTheResolutionIsRecordedBeforeAnyWaiterWakes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var recorded atomic.Bool
		gate := make(chan struct{})
		var openGate sync.Once
		defer openGate.Do(func() { close(gate) }) // a failed assertion must not strand the recorder
		r := newRegistry(t, func(*hold.Hold, hold.Resolution) {
			<-gate // a recorder that has not finished: the waiter must not overtake it
			recorded.Store(true)
		})
		h := begin(t, r, "rule", "req-1")
		woke := make(chan bool, 1)
		go func() { <-h.Done(); woke <- recorded.Load() }()
		released := make(chan struct{})
		go func() {
			if _, err := r.Release("rule"); err != nil {
				t.Error(err)
			}
			close(released)
		}()

		synctest.Wait() // the recorder is parked on the gate, the waiter on Done
		select {
		case <-woke:
			t.Fatal("the waiter woke before the resolution was recorded")
		default:
		}
		openGate.Do(func() { close(gate) })
		if !<-woke {
			t.Fatal("the waiter woke before the resolution was recorded")
		}
		<-released
	})
}

// A loser does not return before the winner has recorded, so that when a release returns, the event that
// proves it exists.
func TestALoserReturnsOnlyAfterTheWinnerRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var recorded atomic.Bool
		release := make(chan struct{})
		var openRelease sync.Once
		defer openRelease.Do(func() { close(release) }) // a failed assertion must not strand the winner
		r := newRegistry(t, func(*hold.Hold, hold.Resolution) {
			<-release
			recorded.Store(true)
		})
		h := begin(t, r, "rule", "req-1")
		go h.Resolve(hold.Discarded, hold.CauseConnectionLost)
		synctest.Wait() // the winner has decided and is parked in its recorder
		if _, decided := h.Current(); !decided {
			t.Fatal("the winner never decided")
		}
		returned := make(chan bool, 1)
		go func() { r.Release("rule"); returned <- recorded.Load() }()
		synctest.Wait() // the loser is parked on the winner's record
		select {
		case <-returned:
			t.Fatal("the loser returned before the winner recorded")
		default:
		}
		openRelease.Do(func() { close(release) })
		if !<-returned {
			t.Fatal("the loser returned before the record existed")
		}
	})
}

// The resolution waits for the events that establish the hold: a hold that loses its connection between
// its start and the recording of its FaultApplied is still recorded after it.
func TestAResolutionIsRecordedOnlyAfterTheHoldWasEstablished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sawCause atomic.Uint64
		var recordedCount atomic.Int32
		r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) { recordedCount.Add(1); sawCause.Store(h.Cause()) })
		h := r.Begin("rule", 1, "req-1", "conn-1", hold.KindRequest)
		done := make(chan struct{})
		go func() { h.Resolve(hold.Discarded, hold.CauseConnectionLost); close(done) }()
		synctest.Wait() // the resolution has decided and is parked on the establishment
		select {
		case <-done:
			t.Fatal("the resolution was recorded before the hold was established")
		default:
		}
		if n := recordedCount.Load(); n != 0 {
			t.Fatalf("%d resolutions were recorded before the hold was established", n)
		}
		h.Establish(42)
		<-done
		if got := sawCause.Load(); got != 42 {
			t.Fatalf("the resolution is caused by the event that established the hold, got %d", got)
		}
	})
}

func TestAReleaseOfARuleThatHoldsNothingIsNotFound(t *testing.T) {
	r := newRegistry(t, nil)
	if _, err := r.Release("nobody"); !errors.Is(err, hold.ErrNoSuchHold) {
		t.Fatalf("want ErrNoSuchHold, got %v", err)
	}
}

// Closing the session discards every unresolved hold, records it, and a hold begun after that is discarded too
// (scenario 5).
func TestClosingTheSessionDiscardsUnresolvedHoldsAndALateHold(t *testing.T) {
	var mu sync.Mutex
	var got []hold.Resolution
	r := newRegistry(t, func(_ *hold.Hold, res hold.Resolution) { mu.Lock(); got = append(got, res); mu.Unlock() })
	a := begin(t, r, "a", "req-1")
	b := begin(t, r, "b", "req-2")
	if _, won := b.Resolve(hold.Released, hold.CauseRelease); !won {
		t.Fatal("setup: b is released first")
	}

	r.DiscardAll(hold.CauseSessionClosed)

	if res, ok := a.Current(); !ok || res != (hold.Resolution{State: hold.Discarded, Cause: hold.CauseSessionClosed}) {
		t.Fatalf("an unresolved hold is discarded by the close, got %v %v", res, ok)
	}
	if res, _ := b.Current(); res.State != hold.Released {
		t.Fatalf("a resolved hold is not touched by the close, got %v", res)
	}
	late := r.Begin("late", 1, "req-3", "conn-1", hold.KindRequest)
	late.Establish(1)
	if res, ok := late.Current(); !ok || res.State != hold.Discarded || res.Cause != hold.CauseSessionClosed {
		t.Fatalf("a hold begun after the close is discarded, got %v %v", res, ok)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("a, b and the late hold are each recorded once, got %v", got)
	}
}

// A rule that made several holds releases them all, and a repeated release returns the same resolutions in the
// order the holds began.
func TestAReleaseResolvesEveryHoldOfTheRuleInOrder(t *testing.T) {
	r := newRegistry(t, nil)
	a := begin(t, r, "rule", "req-1")
	b := begin(t, r, "rule", "req-2")
	res, err := r.Release("rule")
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 || res[0].Hold != a || res[1].Hold != b {
		t.Fatalf("both holds, in order: %v", res)
	}
	for _, x := range res {
		if x.Resolution.State != hold.Released {
			t.Fatalf("each is released: %v", x)
		}
	}
}

func TestHoldIDsAreDistinctAndOpaque(t *testing.T) {
	r := newRegistry(t, nil)
	seen := map[string]bool{}
	for i := 0; i < 50; i++ {
		h := r.Begin("rule", 1, "req", "conn-1", hold.KindRequest)
		h.Establish(1)
		if h.ID() == "" || seen[h.ID()] {
			t.Fatalf("hold id %q is empty or reused", h.ID())
		}
		seen[h.ID()] = true
	}
}

// Each arming of a rule is a distinct generation: a release resolves only what the latest arming made, an earlier
// arming's hold stays held (and is still reached by the close of the session), and a rule whose latest arming has
// held nothing is not found, whatever an earlier arming held.
func TestAReleaseResolvesOnlyTheHoldsOfTheLatestArming(t *testing.T) {
	var recorded []string
	r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) { recorded = append(recorded, h.ID()+":"+res.State.String()) })
	first := r.Begin("rule", arm(r, "rule"), "req-1", "conn-1", hold.KindRequest)
	first.Establish(1)

	if _, err := r.Release("rule"); err != nil {
		t.Fatal(err) // the latest arming made one hold, whether or not the rule is still armed
	}
	again := r.Begin("rule", arm(r, "rule"), "req-2", "conn-1", hold.KindRequest)
	again.Establish(2)
	stale := r.Begin("rule", 1, "req-3", "conn-1", hold.KindRequest) // a request matched under the first arming
	stale.Establish(3)

	res, err := r.Release("rule")
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 1 || res[0].Hold != again || res[0].Resolution.State != hold.Released {
		t.Fatalf("only the new arming's hold is released: %v", res)
	}
	if cur, done := stale.Current(); done {
		t.Fatalf("a hold of an earlier arming is not released by the new one: %v", cur)
	}

	r.DiscardAll(hold.CauseSessionClosed)
	if cur, done := stale.Current(); !done || cur.State != hold.Discarded || cur.Cause != hold.CauseSessionClosed {
		t.Fatalf("the earlier hold is still reached by the close of the session: %v %v", cur, done)
	}
}

func TestAReleaseOfARuleWhoseLatestArmingHeldNothingIsNotFoundWhateverAnEarlierOneHeld(t *testing.T) {
	r := newRegistry(t, nil)
	h := r.Begin("rule", arm(r, "rule"), "req-1", "conn-1", hold.KindRequest)
	h.Establish(1)
	arm(r, "rule")
	if _, err := r.Release("rule"); !errors.Is(err, hold.ErrNoSuchHold) {
		t.Fatalf("the new arming holds nothing yet: %v", err)
	}
	if _, done := h.Current(); done {
		t.Fatal("the refused release touched the earlier hold")
	}
}

// Given a request whose connection was definitively lost before the hold on it began (kfake read it before the
// loss and handled it after), when a release arrives while the hold is being announced, then the hold is
// discarded (connection lost) and never released: the request is never processed. The loss is a fact the hold
// is born with, so no release can win a race against it (ADR-0015 section 3a, "held as lost").
func TestAHoldBegunOnAnAlreadyLostConnectionIsDiscardedWhateverRacesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var resolutions []hold.Resolution
		var mu sync.Mutex
		r := newRegistry(t, func(h *hold.Hold, res hold.Resolution) {
			mu.Lock()
			resolutions = append(resolutions, res)
			mu.Unlock()
		})
		gen := arm(r, "rule")
		lost := make(chan struct{})
		close(lost)

		h := r.BeginLost("rule", gen, "req-1", "conn-1", hold.KindRequest, lost)
		// The release comes between the hold's beginning and its announcement, as it does when a caller releases the
		// rule while the request is being handled: the hold is reachable by it, and not yet established.
		released := make(chan []hold.Resolved, 1)
		go func() {
			out, _ := r.Release("rule")
			released <- out
		}()
		h.Establish(7)

		if out := <-released; len(out) != 1 || out[0].Resolution != (hold.Resolution{State: hold.Discarded, Cause: hold.CauseConnectionLost}) {
			t.Fatalf("a release of a hold on a lost connection reports the discard, got %+v", out)
		}
		<-h.Done()
		res, decided := h.Current()
		if !decided || res.State != hold.Discarded || res.Cause != hold.CauseConnectionLost {
			t.Fatalf("discarded for the lost connection, got %v (decided %v)", res, decided)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(resolutions) != 1 || resolutions[0].State != hold.Discarded {
			t.Fatalf("exactly one resolution, a discard, recorded: %v", resolutions)
		}
	})
}

// Given a held request whose connection is lost, when the watcher of the loss has not run yet (a starved
// goroutine) and a release arrives, then the release finds the loss first and the hold is discarded: whichever
// happened first decides, and the loss signal is the fact, not the moment its watcher is scheduled.
func TestAReleaseAfterALossIsADiscardEvenIfNobodyHasNoticedTheLossYet(t *testing.T) {
	r := newRegistry(t, nil)
	lost := make(chan struct{})
	h := r.BeginLost("rule", arm(r, "rule"), "req-1", "conn-1", hold.KindRequest, lost)
	h.Establish(1)

	early := r.BeginLost("rule2", arm(r, "rule2"), "req-2", "conn-1", hold.KindRequest, lost)
	early.Establish(1)
	out, err := r.Release("rule2")
	if err != nil || out[0].Resolution.State != hold.Released {
		t.Fatalf("a release before the loss wins: %+v %v", out, err)
	}

	close(lost) // the loss; nobody watches it
	out, err = r.Release("rule")
	if err != nil || len(out) != 1 || out[0].Resolution != (hold.Resolution{State: hold.Discarded, Cause: hold.CauseConnectionLost}) {
		t.Fatalf("a release after the loss reports the discard: %+v %v", out, err)
	}
	if res, _ := h.Current(); res.State != hold.Discarded {
		t.Fatalf("the hold on a lost connection was %v", res)
	}
}

// However a release is scheduled against the beginning and the announcement of a hold on a connection that was
// already lost, it never wins: the loss preceded the hold.
func TestAReleaseNeverWinsAgainstALossThatPrecededTheHold(t *testing.T) {
	for i := 0; i < 2000; i++ {
		r := newRegistry(t, nil)
		gen := arm(r, "rule")
		lost := make(chan struct{})
		close(lost)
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
		h := r.BeginLost("rule", gen, "req-1", "conn-1", hold.KindRequest, lost)
		h.Establish(1)
		wg.Wait()
		if res, _ := h.Current(); res.State != hold.Discarded || out[0].Resolution.State != hold.Discarded {
			t.Fatalf("iteration %d: a hold on a lost connection was %v (release reported %v)", i, res, out[0].Resolution)
		}
	}
}
