// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// include_pending (pending_fetch_test.go, pending_fetch_races_test.go) in a synctest bubble over in-memory transports. There the
// order of the arming, the Produce and the Fetch's wake is chosen by the test and every wait is for quiescence, not for a delay: no
// test here sleeps, and none sweeps a race window with delays (a sleep inside a bubble moves the virtual clock, never the real
// interleaving of two goroutines). The randomised real-socket race stays, as TestArmingARuleAsAParkedFetchCompletesAnswersTheFetchExactlyOnce.

// virtualPending is pendingHarness over in-memory transports.
func virtualPending(t *testing.T) (*harness, *kgo.Client, []string) {
	t.Helper()
	h := newVirtualHarness(t, control.Options{})
	started := h.start("s1", &wire.ClusterSpec{
		Brokers: 1, Topics: []*wire.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &wire.KafkaRelease{Major: 3, Minor: 7},
		Endpoints: &wire.EndpointSpec{BasePort: 9092}})
	return h, h.newKgo(started.BootstrapAddresses), started.BootstrapAddresses
}

// newKgo is newKgo on the harness's network.
func (h *harness) newKgo(addrs []string) *kgo.Client {
	h.t.Helper()
	opts := append([]kgo.Opt{kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()), kgo.DisableIdempotentWrite()}, h.kgoOpts()...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(cl.Close)
	return cl
}

// settledCounts reads what the trace recorded of a request once nothing else can still be on its way.
func settledCounts(tl *tail, id string) requestEvents {
	synctest.Wait()
	return countFor(tl, id)
}

// Interleaving A, arm before produce: the rule is acknowledged while the Fetch is parked and before the Produce is sent. The Fetch
// is then answered by the fault alone when the data wakes it (include_pending), or by the data alone (not include_pending), once, and
// observed once.
func TestArmedBeforeTheProduceTheParkedFetchIsAnsweredByTheFaultAloneIfItIncludesPending(t *testing.T) {
	for _, includePending := range []bool{true, false} {
		t.Run(fmt.Sprintf("include_pending=%v", includePending), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, cl, addrs := virtualPending(t)
				producer := h.newKgo(addrs)
				tl := h.follow("s1")
				result := parkedFetchAt(cl, 0, 8000)
				id := nextFetch(tl, map[string]bool{})
				synctest.Wait()

				if err := h.tryArmRule(pendingFetchRule("late", 70, includePending, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				select {
				case got := <-result:
					t.Fatalf("arming alone answered the parked Fetch: %+v", got)
				default:
				}
				produceOn(t, producer)
				got := <-result
				synctest.Wait()
				c := countFor(tl, id)
				if got.err != nil || c.observed != 1 || c.written != 1 {
					t.Fatalf("one observation and one response: %+v %+v", got, c)
				}
				if includePending {
					if got.topLevel != 70 || got.records != 0 || c.applied != 1 {
						t.Fatalf("answered by the fault alone: %+v %+v", got, c)
					}
				} else if got.topLevel != 0 || got.records == 0 || c.applied != 0 {
					t.Fatalf("answered by the data alone: %+v %+v", got, c)
				}
			})
		})
	}
}

// Interleaving B, produce before arm: the Produce is acknowledged and the parked Fetch has been answered with the data before the
// rule is armed. Arming then acts on nothing that is pending: the Fetch stays genuine with no fault recorded for it, and the rule
// is still armed for the next request.
func TestArmedAfterTheProduceCompletedTheFetchTheFetchStaysGenuineAndTheRuleWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, cl, addrs := virtualPending(t)
		producer := h.newKgo(addrs)
		tl := h.follow("s1")
		result := parkedFetchAt(cl, 0, 8000)
		id := nextFetch(tl, map[string]bool{})
		synctest.Wait()

		produceOn(t, producer)
		got := <-result
		synctest.Wait()
		if got.err != nil || got.topLevel != 0 || got.records == 0 {
			t.Fatalf("the Fetch read the record: %+v", got)
		}
		if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
			t.Fatal(err)
		}
		if c := settledCounts(tl, id); c.observed != 1 || c.written != 1 || c.applied != 0 {
			t.Fatalf("a rule armed after the Fetch completed does nothing to it: %+v", c)
		}
		if next := <-parkedFetchAt(cl, 0, 1500); next.err != nil || next.topLevel != 70 {
			t.Fatalf("the rule is still armed and acts on the next Fetch: %+v", next)
		}
	})
}

// Interleaving C, arm while the Produce that completes the Fetch is received but not applied: a request hold keeps the Produce
// between its arrival and its effect, the rule is armed in that window, and the Produce is then released. The Fetch is woken by
// an effect that came after the arming, so it is answered by the fault (include_pending) once.
func TestArmedWhileTheProduceThatWakesTheFetchIsHeldTheFetchIsAnsweredByTheFault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, cl, addrs := virtualPending(t)
		producer := h.newKgo(addrs)
		h.arm("s1", produceRule("hold", wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY, holdRequestAction()))
		tl := h.follow("s1")
		result := parkedFetchAt(cl, 0, 8000)
		id := nextFetch(tl, map[string]bool{})
		produced := make(chan struct{})
		go func() { defer close(produced); produceOn(t, producer) }()
		tl.await("the Produce is held", isApplied)
		synctest.Wait()
		select {
		case got := <-result:
			t.Fatalf("the Fetch was answered while the Produce that wakes it is held: %+v", got)
		default:
		}

		if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
			t.Fatal(err)
		}
		h.mustRelease("s1", "hold")
		<-produced
		got := <-result
		c := settledCounts(tl, id)
		if got.err != nil || got.topLevel != 70 || got.records != 0 || c.observed != 1 || c.applied != 1 || c.written != 1 {
			t.Fatalf("answered once, by the fault, for the Fetch observed once: %+v %+v", got, c)
		}
	})
}

// Interleaving D, the arming and the Produce at one instant: both start behind a barrier, in each order of launch, many times over.
// Whichever the broker saw first, the Fetch is answered exactly once, by the fault alone or by the data alone, observed once; without
// include_pending it is never faulted. What this fixes is the instant and the barrier; which of the two the broker saw first inside
// that instant is the scheduler's, which is why the invariant, not an outcome, is asserted. Its real-time twin sweeps that window.
func TestArmingAndTheProduceAtOneInstantAnswerTheParkedFetchExactlyOnce(t *testing.T) {
	for _, includePending := range []bool{true, false} {
		for _, armFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("include_pending=%v/arm_launched_first=%v", includePending, armFirst), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h, cl, addrs := virtualPending(t)
					producer := h.newKgo(addrs)
					tl := h.follow("s1")
					seen := map[string]bool{}
					faulted, genuine := 0, 0
					for i := 0; i < raceIterations(); i++ {
						result := parkedFetchAt(cl, int64(i), 8000)
						id := nextFetch(tl, seen)
						synctest.Wait()
						ruleID := fmt.Sprintf("late-%d", i)
						start := make(chan struct{})
						var wg sync.WaitGroup
						var armErr error
						arm := func() {
							defer wg.Done()
							<-start
							armErr = h.tryArmRule(pendingFetchRule(ruleID, 70, includePending, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY))
						}
						prod := func() {
							defer wg.Done()
							<-start
							produceOn(t, producer)
						}
						wg.Add(2)
						if armFirst {
							go arm()
							go prod()
						} else {
							go prod()
							go arm()
						}
						synctest.Wait() // both are at the barrier
						close(start)
						wg.Wait()
						if armErr != nil {
							t.Fatalf("iteration %d: %v", i, armErr)
						}
						got := <-result
						if got.err != nil {
							t.Fatalf("iteration %d: %v", i, got.err)
						}
						c := settledCounts(tl, id)
						if c.observed != 1 || c.written != 1 || c.applied > 1 {
							t.Fatalf("iteration %d: one observation, one response, at most one fault: %+v", i, c)
						}
						switch {
						case got.topLevel == 70 && got.records == 0 && c.applied == 1:
							if !includePending {
								t.Fatalf("iteration %d: a rule that does not include pending requests faulted a pending Fetch", i)
							}
							faulted++
						case got.topLevel == 0 && got.records > 0 && c.applied == 0:
							genuine++
						default:
							t.Fatalf("iteration %d: the answer and the trace disagree: %+v %+v", i, got, c)
						}
						h.disarmRule(ruleID)
					}
					t.Logf("include_pending=%v: %d faulted, %d genuine of %d", includePending, faulted, genuine, raceIterations())
				})
			})
		}
	}
}

// A parked Fetch whose client has gone is answered to nobody, and a pending rule is not spent on it. Over the in-memory network the
// close is seen by the broker by the time the bubble is quiescent, so no delay stands in for "the broker notices" or "the Fetch wakes".
// Real-TCP twin: TestAPendingRuleIsNotSpentOnAFetchWhoseClientHasGone.
func TestAPendingRuleIsNotSpentOnAFetchWhoseClientHasGoneOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, addrs := virtualPending(t)
		gone := h.newKgo(addrs)
		_ = parkedFetch(gone)
		h.collectUntil("s1", isFetchObserved)
		if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
			t.Fatal(err)
		}
		gone.Close()
		synctest.Wait() // the broker has noticed the closed connection
		produceToT2(t, h, addrs)
		synctest.Wait() // the parked Fetch has woken
		live := h.newKgo(addrs)
		if next := <-parkedFetch(live); next.err != nil || next.topLevel != 70 {
			t.Fatalf("the rule was spent on a Fetch nobody was waiting for: %+v", next)
		}
	})
}

func produceToT2(t *testing.T, h *harness, addrs []string) {
	t.Helper()
	produceOn(t, h.newKgo(addrs))
}

// The abandoned Fetch of a client that went: the fault is applied at most once and at most one response is written for it, and the
// next Fetch of a live client is accounted for exactly. Real-TCP twin: TestAParkedFetchWhoseClientIsGoneIsNotAnsweredTwiceAndTheRuleCountsItOnce.
func TestAParkedFetchWhoseClientIsGoneIsNotAnsweredTwiceAndTheRuleCountsItOnceOnTheVirtualNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, addrs := virtualPending(t)
		tl := h.follow("s1")
		doomed := h.newKgo(addrs)
		result := parkedFetchAt(doomed, 0, 8000)
		id := nextFetch(tl, map[string]bool{})
		doomed.Close()
		<-result
		if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
			t.Fatal(err)
		}
		produceToT2(t, h, addrs)
		c := settledCounts(tl, id)
		t.Logf("the abandoned Fetch: %+v", c)
		if c.applied > 1 || c.written > 1 || c.observed != 1 {
			t.Fatalf("at most one fault and one response for the abandoned request: %+v", c)
		}
		next := <-parkedFetchAt(h.newKgo(addrs), 0, 1500)
		if c.applied == 1 {
			if next.err != nil || next.topLevel != 0 || next.records == 0 {
				t.Fatalf("the rule's one fault was spent on the abandoned Fetch; the live one is genuine: %+v", next)
			}
		} else if next.err != nil || next.topLevel != 70 {
			t.Fatalf("the abandoned Fetch never reached the rule, so the live Fetch is its first occurrence: %+v", next)
		}
	})
}
