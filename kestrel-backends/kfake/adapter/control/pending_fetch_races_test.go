// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package control_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// Verification of include_pending (slice 2, #56): the races of arming against completion, occurrence counting, cancellation, connection
// loss and exactly-once application of the fault. The iteration count of the race test is KESTREL_PENDING_RACES (default 25).

func raceIterations() int {
	if n, err := strconv.Atoi(os.Getenv("KESTREL_PENDING_RACES")); err == nil && n > 0 {
		return n
	}
	return 25
}

// parkedFetchAt is parkedFetch from an offset, with its own wait, on a client of its own choosing.
func parkedFetchAt(cl *kgo.Client, offset int64, waitMillis int32) <-chan fetchResult {
	out := make(chan fetchResult, 1)
	go func() {
		req := kmsg.NewPtrFetchRequest()
		req.SetVersion(11)
		req.ReplicaID, req.SessionEpoch, req.MaxBytes, req.MinBytes, req.MaxWaitMillis = -1, -1, 1<<20, 1, waitMillis
		topic := kmsg.NewFetchRequestTopic()
		topic.Topic = "t"
		part := kmsg.NewFetchRequestTopicPartition()
		part.FetchOffset, part.PartitionMaxBytes, part.CurrentLeaderEpoch, part.LastFetchedEpoch = offset, 1<<20, -1, -1
		topic.Partitions = append(topic.Partitions, part)
		req.Topics = append(req.Topics, topic)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err := cl.Request(ctx, req)
		if err != nil {
			out <- fetchResult{err: err}
			return
		}
		fr := resp.(*kmsg.FetchResponse)
		r := fetchResult{topLevel: fr.ErrorCode}
		for _, tp := range fr.Topics {
			for _, p := range tp.Partitions {
				r.records += len(p.RecordBatches)
			}
		}
		out <- r
	}()
	return out
}

func newKgo(t *testing.T, addrs []string) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addrs...), kgo.RequestRetries(0), kgo.MaxVersions(kversion.V3_0_0()), kgo.DisableIdempotentWrite())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func produceOn(t *testing.T, cl *kgo.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Value: []byte("v")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// nextFetch awaits the next Fetch observation whose request id was not seen, and returns its id.
func nextFetch(tl *tail, seen map[string]bool) string {
	ev := tl.await("a new Fetch is observed", func(ev *wire.ScenarioEvent) bool {
		return isFetchObserved(ev) && !seen[ev.GetRequestObserved().GetRequestId()]
	})
	id := ev.GetRequestObserved().GetRequestId()
	seen[id] = true
	return id
}

func awaitResponse(tl *tail, id string) {
	tl.await("the response of "+id, func(ev *wire.ScenarioEvent) bool {
		return ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == id
	})
}

// requestEvents counts, for one request id, what the trace recorded of it.
type requestEvents struct{ observed, applied, written int }

func countFor(tl *tail, id string) requestEvents { return countForEvents(tl.snapshot(), id) }

func countForEvents(events []*wire.ScenarioEvent, id string) requestEvents {
	var c requestEvents
	for _, ev := range events {
		switch {
		case ev.GetRequestObserved() != nil && ev.GetRequestObserved().RequestId == id:
			c.observed++
		case ev.GetFaultApplied() != nil && ev.GetFaultApplied().RequestId == id:
			c.applied++
		case ev.GetResponseWritten() != nil && ev.GetResponseWritten().RequestId == id:
			c.written++
		}
	}
	return c
}

func (h *harness) tryArmRule(rule *wire.FaultRule) error {
	_, err := h.client.ArmRule(context.Background(), &wire.ArmRuleRequest{SessionId: "s1", Rule: rule})
	return err
}

func (h *harness) disarmRule(id string) {
	_, _ = h.client.DisarmRule(context.Background(), &wire.DisarmRuleRequest{SessionId: "s1", RuleId: id})
}

// armDelay and produceDelay sweep the relative timing of the arming and the Produce that completes the Fetch across the iterations (the
// arming first by up to 3 ms, the Produce first by up to 3 ms), so the race window is crossed rather than hoped for.
func armDelay(i int) time.Duration {
	if d := i%61 - 30; d > 0 {
		return time.Duration(d) * 100 * time.Microsecond
	}
	return 0
}

func produceDelay(i int) time.Duration {
	if d := i%61 - 30; d < 0 {
		return time.Duration(-d) * 100 * time.Microsecond
	}
	return 0
}

// This is the real-time, real-socket search of the race window: the delays sweep the relative timing across real scheduler
// interleavings, which a bubble cannot do. The explicit interleavings are in pending_fetch_virtual_test.go.
//
// Given a parked Fetch, when a rule is armed at the very moment the Fetch is completed (the arming and the Produce that wakes it start
// together), then whichever order the broker saw them in, the Fetch is answered exactly once: either by the fault alone (code 70, no
// records, one FaultApplied for that request) or by the data alone (no FaultApplied for it); never both, never two fault answers; and it
// was observed once. Without include_pending the Fetch is never faulted.
func TestArmingARuleAsAParkedFetchCompletesAnswersTheFetchExactlyOnceOverRealTCP(t *testing.T) {
	for _, includePending := range []bool{true, false} {
		t.Run(fmt.Sprintf("include_pending=%v", includePending), func(t *testing.T) {
			h, cl, addrs := pendingHarness(t)
			producer := newKgo(t, addrs)
			tl := h.follow("s1")
			seen := map[string]bool{}
			faulted, genuine := 0, 0
			for i := 0; i < raceIterations(); i++ {
				result := parkedFetchAt(cl, int64(i), 8000)
				id := nextFetch(tl, seen)
				ruleID := fmt.Sprintf("late-%d", i)
				start := make(chan struct{})
				var wg sync.WaitGroup
				var armErr error
				wg.Add(2)
				go func() {
					defer wg.Done()
					<-start
					time.Sleep(armDelay(i)) // real time on purpose: the sweep of the race window is the test (see the comment above the test)
					armErr = h.tryArmRule(pendingFetchRule(ruleID, 70, includePending, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY))
				}()
				go func() {
					defer wg.Done()
					<-start
					time.Sleep(produceDelay(i)) // real time on purpose, as above
					produceOn(t, producer)
				}()
				close(start)
				wg.Wait()
				if armErr != nil {
					t.Fatalf("iteration %d: %v", i, armErr)
				}
				got := <-result
				if got.err != nil {
					t.Fatalf("iteration %d: %v", i, got.err)
				}
				awaitResponse(tl, id)
				c := countFor(tl, id)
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
	}
}

// A rule armed while the Fetch is parked and then disarmed before the Fetch completes never acts on it.
func TestADisarmedRuleDoesNotActOnTheParkedFetchItWasArmedWhileParked(t *testing.T) {
	h, cl, addrs := pendingHarness(t)
	tl := h.follow("s1")
	result := parkedFetchAt(cl, 0, 8000)
	id := nextFetch(tl, map[string]bool{})
	if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
		t.Fatal(err)
	}
	h.disarmRule("late")
	produceOn(t, newKgo(t, addrs))
	got := <-result
	if got.err != nil || got.topLevel != 0 || got.records == 0 {
		t.Fatalf("the Fetch reads the record: %+v", got)
	}
	awaitResponse(tl, id)
	if c := countFor(tl, id); c.applied != 0 || c.written != 1 {
		t.Fatalf("no fault was applied to the Fetch of a disarmed rule: %+v", c)
	}
}

// Closing the session while the Fetch is parked: no fault is delivered after the close.
func TestClosingTheSessionWhileAFetchIsParkedWithAPendingRuleLeavesNothingApplied(t *testing.T) {
	h, cl, _ := pendingHarness(t)
	tl := h.follow("s1")
	result := parkedFetchAt(cl, 0, 8000)
	id := nextFetch(tl, map[string]bool{})
	if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
		t.Fatal(err)
	}
	if _, err := h.client.CloseSession(context.Background(), &wire.CloseSessionRequest{SessionId: "s1"}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-result:
		if got.err == nil && got.topLevel == 70 {
			t.Fatalf("a fault was delivered after the session closed: %+v", got)
		}
	case <-time.After(30 * time.Second): // a watchdog that bounds a hung test, never part of a verdict
		t.Fatal("the client of the parked Fetch is left waiting by a closed session")
	}
	if c := countFor(tl, id); c.applied != 0 {
		t.Fatalf("no fault applied at close: %+v", c)
	}
}

// The client of the parked Fetch goes away. A rule armed afterwards that asks for pending requests may be offered the request when it
// wakes, but the fault is applied at most once and at most one response is written for it; the rule fires once for its one occurrence, so
// the next Fetch of a live client is accounted for exactly (genuine if the abandoned one spent the rule, faulted if it never reached it).
func TestAParkedFetchWhoseClientIsGoneIsNotAnsweredTwiceAndTheRuleCountsItOnce(t *testing.T) {
	h, _, addrs := pendingHarness(t)
	tl := h.follow("s1")
	doomed := newKgo(t, addrs)
	result := parkedFetchAt(doomed, 0, 8000)
	id := nextFetch(tl, map[string]bool{})
	doomed.Close()
	<-result
	if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
		t.Fatal(err)
	}
	produceOn(t, newKgo(t, addrs))
	// No pause stands in for the abandoned Fetch's wake: the live client's Fetch is issued next, the rule's single fire is spent on
	// exactly one of the two, and once the live Fetch's response is recorded the evidence for both is concluded (a rule spent on the
	// abandoned Fetch cannot be spent again, and one the live Fetch spent was never spent before it).
	seen := map[string]bool{id: true}
	nextResult := parkedFetchAt(newKgo(t, addrs), 0, 1500)
	nextID := nextFetch(tl, seen)
	next := <-nextResult
	awaitResponse(tl, nextID)
	// The live Fetch's response concludes the live Fetch and nothing else: a record of the abandoned one can still come after it. The
	// counts are therefore taken over the completed trace of the session, which ends when the session is closed and its recorder has
	// delivered everything, not over a sample taken when the live Fetch finished.
	events := h.closeAndCollect("s1", func() {})
	c := countForEvents(events, id)
	t.Logf("the abandoned Fetch: %+v", c)
	if c.applied > 1 || c.written > 1 || c.observed != 1 {
		t.Fatalf("at most one fault and one response for the abandoned request: %+v", c)
	}
	if n := count(events, isApplied); n != 1 {
		t.Fatalf("the rule's single fire is applied once in all: %d", n)
	}
	if c.applied == 1 {
		if next.err != nil || next.topLevel != 0 || next.records == 0 {
			t.Fatalf("the rule's one fault was spent on the abandoned Fetch; the live one is genuine: %+v", next)
		}
	} else if next.err != nil || next.topLevel != 70 {
		t.Fatalf("the abandoned Fetch never reached the rule, so the live Fetch is its first occurrence: %+v", next)
	}
}

// Two Fetches parked, a rule that includes pending requests armed with a single fire, and one Produce that wakes both: the rule fires
// exactly once, on exactly one of them, and the other is answered with its data.
func TestARuleThatIncludesPendingRequestsCountsEachAdoptedFetchOnce(t *testing.T) {
	h, _, addrs := pendingHarness(t)
	tl := h.follow("s1")
	a, b := newKgo(t, addrs), newKgo(t, addrs)
	seen := map[string]bool{}
	ra := parkedFetchAt(a, 0, 8000)
	ida := nextFetch(tl, seen)
	rb := parkedFetchAt(b, 0, 8000)
	idb := nextFetch(tl, seen)
	if err := h.tryArmRule(pendingFetchRule("late", 70, true, wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY)); err != nil {
		t.Fatal(err)
	}
	produceOn(t, newKgo(t, addrs))
	ga, gb := <-ra, <-rb
	faulted := 0
	for _, g := range []fetchResult{ga, gb} {
		if g.err != nil {
			t.Fatal(g.err)
		}
		if g.topLevel == 70 {
			faulted++
		} else if g.records == 0 {
			t.Fatalf("a Fetch that was not faulted reads the record: %+v", g)
		}
	}
	if faulted != 1 {
		t.Fatalf("exactly one adopted Fetch is the first occurrence: %+v %+v", ga, gb)
	}
	t.Logf("the first parked Fetch faulted: %v (first %+v, second %+v)", ga.topLevel == 70, ga, gb)
	awaitResponse(tl, ida)
	awaitResponse(tl, idb)
	if n := count(tl.snapshot(), isApplied); n != 1 {
		t.Fatalf("one FaultApplied in all: %d", n)
	}
}
