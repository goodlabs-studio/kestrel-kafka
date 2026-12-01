// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package recorder_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/recorder"
)

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return c
}

func record(t *testing.T, r *recorder.Recorder, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved, RequestID: "req"}); err != nil {
			t.Fatalf("record: %v", err)
		}
	}
}

func next(t *testing.T, s *recorder.Subscription) recorder.Event {
	t.Helper()
	ev, err := s.Next(ctx(t))
	if err != nil {
		t.Fatalf("next: %v", err)
	}
	return ev
}

func subscribe(t *testing.T, r *recorder.Recorder, pos recorder.Position) *recorder.Subscription {
	t.Helper()
	s, err := r.Subscribe(pos)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// A subscriber that attaches after events were recorded replays them from the start.
func TestLateSubscriberReplaysFromTheStartOfTheSession(t *testing.T) {
	r := recorder.New()
	armed, _ := r.Record(recorder.Event{Kind: recorder.KindRuleArmed, RuleID: "r1"})
	record(t, r, 2)

	s := subscribe(t, r, recorder.StartOfSession())

	if first := next(t, s); first.Seq != armed.Seq || first.Kind != recorder.KindRuleArmed {
		t.Fatalf("first replayed event = %+v, want the RuleArmed event at %d", first, armed.Seq)
	}
	if got := next(t, s).Seq; got != 2 {
		t.Fatalf("second = %d", got)
	}
}

func TestSequencesStartAtOne(t *testing.T) {
	r := recorder.New()
	if r.Latest() != 0 {
		t.Fatalf("latest before any event = %d", r.Latest())
	}
	ev, _ := r.Record(recorder.Event{Kind: recorder.KindRuleArmed})
	if ev.Seq != 1 {
		t.Fatalf("first sequence = %d, want 1", ev.Seq)
	}
	if _, err := r.Subscribe(recorder.From(0)); err == nil {
		t.Fatal("from(0) must be rejected: zero means no position")
	}
}

// Two subscribers at different positions get independent, correctly ordered streams.
func TestSubscribersAtDifferentPositionsAreIndependent(t *testing.T) {
	r := recorder.New()
	record(t, r, 5)
	a := subscribe(t, r, recorder.From(1))
	b := subscribe(t, r, recorder.From(4))

	if got := next(t, b).Seq; got != 4 {
		t.Fatalf("b first = %d", got)
	}
	for want := uint64(1); want <= 5; want++ {
		if got := next(t, a).Seq; got != want {
			t.Fatalf("a = %d, want %d", got, want)
		}
	}
	if got := next(t, b).Seq; got != 5 {
		t.Fatalf("b second = %d", got)
	}
}

// A slow subscriber that loses retained events fails alone; the others keep going.
func TestASlowSubscriberFailsAloneAndOthersContinue(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(8))
	slow := subscribe(t, r, recorder.StartOfSession())
	fast := subscribe(t, r, recorder.StartOfSession())

	var want uint64
	for i := 0; i < 40; i++ {
		record(t, r, 1)
		want++
		if got := next(t, fast).Seq; got != want { // the fast subscriber keeps up
			t.Fatalf("fast = %d, want %d", got, want)
		}
	}

	_, err := slow.Next(ctx(t))
	var lost *recorder.LostError
	if !errors.As(err, &lost) || !errors.Is(err, recorder.ErrObservationLost) {
		t.Fatalf("slow subscriber error = %v, want observation lost", err)
	}
	if lost.Requested != 1 || lost.Oldest != 33 {
		t.Fatalf("lost = %+v, want requested 1 and oldest 33 of 40 with capacity 8", lost)
	}
	// A failed subscription stays failed: it does not skip ahead.
	if _, err := slow.Next(ctx(t)); !errors.Is(err, recorder.ErrObservationLost) {
		t.Fatalf("a failed subscription resumed: %v", err)
	}
	record(t, r, 1)
	if got := next(t, fast).Seq; got != 41 {
		t.Fatalf("fast after the other failed = %d", got)
	}
}

func TestSessionCloseWithTheCompleteHistoryDrainsAndCompletes(t *testing.T) {
	r := recorder.New()
	record(t, r, 3)
	s := subscribe(t, r, recorder.StartOfSession())
	r.Close()

	for want := uint64(1); want <= 3; want++ {
		if got := next(t, s).Seq; got != want {
			t.Fatalf("drained %d, want %d", got, want)
		}
	}
	if _, err := s.Next(ctx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("after draining: %v, want EOF", err)
	}
}

func TestSessionCloseAfterNeededEventsWereEvictedIsALossNotACompletion(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(4))
	s := subscribe(t, r, recorder.StartOfSession())
	record(t, r, 10)
	r.Close()

	_, err := s.Next(ctx(t))
	if !errors.Is(err, recorder.ErrObservationLost) {
		t.Fatalf("close after eviction ended with %v, want observation lost, never a normal completion", err)
	}
	if errors.Is(err, io.EOF) {
		t.Fatal("a gap was concealed by a normal completion")
	}
}

// Recording from many goroutines yields unique, gap-free sequences.
func TestConcurrentRecordingIsGapFree(t *testing.T) {
	const workers, each = 8, 500
	r := recorder.New(recorder.WithCapacity(workers * each))
	var wg sync.WaitGroup
	seen := make(chan uint64, workers*each)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				ev, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved})
				if err != nil {
					t.Errorf("record: %v", err)
					return
				}
				seen <- ev.Seq
			}
		}()
	}
	wg.Wait()
	close(seen)

	unique := make(map[uint64]bool)
	for seq := range seen {
		if unique[seq] {
			t.Fatalf("sequence %d assigned twice", seq)
		}
		unique[seq] = true
	}
	for seq := uint64(1); seq <= workers*each; seq++ {
		if !unique[seq] {
			t.Fatalf("sequence %d never assigned: a gap", seq)
		}
	}
	// What is stored matches what was assigned, in order.
	s := subscribe(t, r, recorder.StartOfSession())
	for want := uint64(1); want <= workers*each; want++ {
		if got := next(t, s).Seq; got != want {
			t.Fatalf("stored order: got %d, want %d", got, want)
		}
	}
}

// A subscriber that mutates what it received changes nothing for anyone else.
func TestAReceivedEventIsTheSubscribersOwnCopy(t *testing.T) {
	r := recorder.New()
	code := int16(7)
	recorded, _ := r.Record(recorder.Event{
		Kind:       recorder.KindRequestObserved,
		Partitions: []recorder.PartitionRef{{Topic: recorder.TopicRef{Name: "orders"}, Partition: 0}},
		ErrorCode:  &code,
	})
	a := subscribe(t, r, recorder.StartOfSession())
	b := subscribe(t, r, recorder.StartOfSession())

	got := next(t, a)
	got.Partitions[0].Topic.Name = "tampered"
	*got.ErrorCode = 99
	recorded.Partitions[0].Topic.Name = "also tampered"

	other := next(t, b)
	if other.Partitions[0].Topic.Name != "orders" || *other.ErrorCode != 7 {
		t.Fatalf("another subscriber saw the mutation: %+v", other)
	}
	again := subscribe(t, r, recorder.StartOfSession())
	if replay := next(t, again); replay.Partitions[0].Topic.Name != "orders" {
		t.Fatalf("the retained event was changed: %+v", replay)
	}
}

func TestAnEvictedPositionFailsImmediatelyAndExplicitly(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(4))
	record(t, r, 10)

	_, err := r.Subscribe(recorder.From(2))

	var lost *recorder.LostError
	if !errors.As(err, &lost) {
		t.Fatalf("subscribe from an evicted position = %v, want a LostError at once", err)
	}
	if lost.Requested != 2 || lost.Oldest != 7 {
		t.Fatalf("lost = %+v, want requested 2 and oldest 7", lost)
	}
	// The oldest retained position is still fine.
	if s, err := r.Subscribe(recorder.From(7)); err != nil {
		t.Fatalf("from the oldest retained: %v", err)
	} else {
		s.Close()
	}
}

// A live subscription starts at exactly the first event recorded after it is established, even
// while other goroutines are recording, with no event lost or repeated at the boundary.
//
// The writers are paced. Unthrottled, four goroutines can record more than the ring holds while the
// reader is descheduled (a loaded CI runner, -race, one CPU), and the reader is then rightly told it
// lost events: that is the recorder working, not the boundary being wrong. The test is about the
// boundary, so it must not depend on the reader out-running the writers.
//
// The pacing sleep is real and the test stays out of a bubble on purpose: its claim is that Subscribe races Record
// on real parallel threads. In a bubble the clock only advances once the reader is blocked, so the writers would be
// asleep for every Subscribe and the race it states would never run.
func TestALiveSubscriptionStartsWithoutLosingOrRepeatingAtTheBoundary(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(1 << 18))
	stop := make(chan struct{})
	var recording sync.WaitGroup
	for w := 0; w < 4; w++ {
		recording.Add(1)
		go func() {
			defer recording.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved}); err != nil {
						return
					}
					time.Sleep(50 * time.Microsecond)
				}
			}
		}()
	}
	defer func() {
		close(stop)
		recording.Wait()
	}()

	for i := 0; i < 50; i++ {
		s, err := r.Subscribe(recorder.Live())
		if err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		start := s.Position()
		for want := start; want < start+30; want++ {
			ev, err := s.Next(ctx(t))
			if err != nil {
				t.Fatalf("next: %v", err)
			}
			if ev.Seq != want {
				t.Fatalf("live subscription established at %d delivered %d, want %d", start, ev.Seq, want)
			}
		}
		s.Close()
	}
}

func TestLiveSkipsWhatWasAlreadyRecorded(t *testing.T) {
	r := recorder.New()
	record(t, r, 3)
	s := subscribe(t, r, recorder.Live())
	record(t, r, 1)

	if got := next(t, s).Seq; got != 4 {
		t.Fatalf("first live event = %d, want 4", got)
	}
}

func TestRecordingNeverConsumesASequenceItCannotStore(t *testing.T) {
	r := recorder.New()
	record(t, r, 2)
	r.Close()

	if _, err := r.Record(recorder.Event{Kind: recorder.KindRuleArmed}); !errors.Is(err, recorder.ErrClosed) {
		t.Fatalf("record after close = %v", err)
	}
	if r.Latest() != 2 {
		t.Fatalf("a failed record consumed a sequence: latest = %d", r.Latest())
	}
	r.Close() // idempotent
}

func TestAFailedRecorderFailsEverySubscriptionAndEveryRecord(t *testing.T) {
	r := recorder.New()
	record(t, r, 2)
	s := subscribe(t, r, recorder.StartOfSession())
	r.Fail(errors.New("disk on fire"))

	if _, err := s.Next(ctx(t)); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("subscription on a failed recorder = %v", err)
	}
	if _, err := r.Record(recorder.Event{}); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("record on a failed recorder = %v", err)
	}
	if _, err := r.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("subscribe on a failed recorder = %v", err)
	}
	if r.Latest() != 2 {
		t.Fatalf("latest = %d", r.Latest())
	}
}

func TestAnOversizeEventIsRecordedTruncatedWithAMarkerNotDropped(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(1024))
	var parts []recorder.PartitionRef
	for i := 0; i < 10_000; i++ {
		parts = append(parts, recorder.PartitionRef{Topic: recorder.TopicRef{Name: "orders"}, Partition: int32(i)})
	}
	rec, err := r.Record(recorder.Event{
		Kind:       recorder.KindRequestObserved,
		RequestID:  "req-1",
		Partitions: parts,
	})
	if err != nil {
		t.Fatalf("record: %v", err)
	}

	s := subscribe(t, r, recorder.StartOfSession())
	got := next(t, s)

	if got.Seq != rec.Seq {
		t.Fatalf("the oversize event was dropped or renumbered: %d", got.Seq)
	}
	if !got.Truncated || !got.PartitionsTruncated {
		t.Fatalf("truncation is not marked: %+v", got)
	}
	if len(got.Partitions) == 0 || len(got.Partitions)+got.PartitionsOmitted != 10_000 {
		t.Fatalf("kept %d and omitted %d of 10000: the cut must be accounted for", len(got.Partitions), got.PartitionsOmitted)
	}
	if got.Partitions[0].Partition != 0 {
		t.Fatal("what is kept must be a prefix")
	}
	if got.RequestID != "req-1" {
		t.Fatalf("a structural field was altered: %q", got.RequestID)
	}
}

func TestAnEventWithinTheBoundIsNotMarkedTruncated(t *testing.T) {
	r := recorder.New()
	ev, _ := r.Record(recorder.Event{
		Kind:       recorder.KindRequestObserved,
		Partitions: []recorder.PartitionRef{{Topic: recorder.TopicRef{Name: "orders"}}},
	})
	if ev.Truncated || ev.PartitionsTruncated || ev.PartitionsOmitted != 0 {
		t.Fatalf("a small event was marked truncated: %+v", ev)
	}
}

func TestNextHonoursItsContextAndIsNotTerminal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := recorder.New()
		defer r.Close() // ends the notifier goroutine, which a bubble does not outlive
		s := subscribe(t, r, recorder.StartOfSession())

		const bound = 20 * time.Millisecond
		short, cancel := context.WithTimeout(context.Background(), bound)
		defer cancel()
		start := time.Now()
		result := make(chan error, 1)
		go func() { _, err := s.Next(short); result <- err }()

		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("next returned %v one nanosecond before its context's deadline", err)
		default:
		}
		time.Sleep(time.Nanosecond)
		err := <-result
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("next with nothing to read = %v", err)
		}
		if elapsed := time.Since(start); elapsed != bound {
			t.Fatalf("next returned after %v, want exactly its context's deadline %v", elapsed, bound)
		}
		record(t, r, 1)
		if got := next(t, s).Seq; got != 1 {
			t.Fatalf("after a context timeout the subscription must still work: %d", got)
		}
	})
}

func TestEventIDsAreDerivedFromSequence(t *testing.T) {
	r := recorder.New()
	ev, _ := r.Record(recorder.Event{})
	if ev.ID() != "evt-1" {
		t.Fatalf("id = %q", ev.ID())
	}
}

// Identifiers and correlation fields are structural: they are recorded exactly, never shortened,
// whatever the event-size bound is. Two ids sharing a long prefix must stay distinguishable.
func TestStructuralFieldsAreNeverTruncated(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(10)) // far smaller than the identifiers below
	prefix := strings.Repeat("p", 300)
	a, err := r.Record(recorder.Event{Kind: recorder.KindRuleMatched, RuleID: prefix + "-a", RequestID: prefix + "-1", ScopeKey: prefix + "-0"})
	if err != nil {
		t.Fatalf("record: %v", err)
	}
	b, _ := r.Record(recorder.Event{Kind: recorder.KindRuleMatched, RuleID: prefix + "-b"})

	if a.RuleID != prefix+"-a" || a.RequestID != prefix+"-1" || a.ScopeKey != prefix+"-0" {
		t.Fatalf("a structural field was altered: %+v", a)
	}
	if a.RuleID == b.RuleID {
		t.Fatal("two distinct rule ids became indistinguishable")
	}
	if a.Truncated {
		t.Fatal("an event whose only large fields are structural is not truncated")
	}
}

// The size bound has one defined meaning: it bounds the optional payload, the partition summary.
func TestTheEventSizeBoundAppliesToTheOptionalPayloadOnly(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(5)) // smaller than any one partition entry
	id := strings.Repeat("i", 250)
	ev, err := r.Record(recorder.Event{
		Kind:       recorder.KindRequestObserved,
		RequestID:  id,
		Partitions: []recorder.PartitionRef{{Topic: recorder.TopicRef{Name: "orders"}, Partition: 0}},
	})
	if err != nil {
		t.Fatalf("record: %v", err)
	}
	if ev.RequestID != id {
		t.Fatal("the identifier was cut to honour the bound")
	}
	if len(ev.Partitions) != 0 || ev.PartitionsOmitted != 1 || !ev.PartitionsTruncated || !ev.Truncated {
		t.Fatalf("the payload must be omitted whole and marked: %+v", ev)
	}
}

// A value is never shortened: an entry that does not fit is omitted and counted.
func TestPartitionEntriesAreOmittedWholeNeverShortened(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(64))
	ev, _ := r.Record(recorder.Event{
		Kind: recorder.KindRequestObserved,
		Partitions: []recorder.PartitionRef{
			{Topic: recorder.TopicRef{Name: "orders"}, Partition: 0},
			{Topic: recorder.TopicRef{Name: strings.Repeat("t", 500)}, Partition: 1},
			{Topic: recorder.TopicRef{Name: "later"}, Partition: 2},
		},
	})
	if len(ev.Partitions) != 1 || ev.Partitions[0].Topic.Name != "orders" || ev.PartitionsOmitted != 2 {
		t.Fatalf("kept %+v omitted %d", ev.Partitions, ev.PartitionsOmitted)
	}
}

// A structural field beyond the hard cap is a defect at its creation boundary. The recorder
// refuses it, consuming no sequence, instead of recording a corrupted identifier.
func TestAnAbsurdStructuralFieldIsRefusedNotShortened(t *testing.T) {
	r := recorder.New()
	_, err := r.Record(recorder.Event{Kind: recorder.KindRuleMatched, RuleID: strings.Repeat("x", recorder.MaxStructuralBytes+1)})
	if !errors.Is(err, recorder.ErrFieldTooLong) {
		t.Fatalf("record = %v, want ErrFieldTooLong", err)
	}
	if r.Latest() != 0 {
		t.Fatal("a refused event consumed a sequence")
	}
	if _, err := r.Record(recorder.Event{Kind: recorder.KindRuleMatched, RuleID: strings.Repeat("x", recorder.MaxStructuralBytes)}); err != nil {
		t.Fatalf("a field at the cap is fine: %v", err)
	}
}

// Closing a subscription wakes a reader that is blocked in Next.
func TestClosingASubscriptionWakesABlockedReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := recorder.New()
		defer r.Close() // ends the notifier goroutine, which a bubble does not outlive
		s := subscribe(t, r, recorder.StartOfSession())
		result := make(chan error, 1)
		go func() {
			_, err := s.Next(context.Background()) // nothing is ever recorded: it blocks
			result <- err
		}()
		synctest.Wait() // the reader is blocked in Next
		select {
		case err := <-result:
			t.Fatalf("the reader returned %v before the subscription was closed", err)
		default:
		}

		s.Close()

		if err := <-result; !errors.Is(err, io.EOF) {
			t.Fatalf("woken reader got %v, want EOF", err)
		}
	})
}

// A reader that is racing the close of its subscription and a record always returns: it is never left blocked.
// The bubble reports a reader left blocked as a deadlock, with no time bound to guess.
func TestConcurrentCloseAndReadNeverHangs(t *testing.T) {
	for i := 0; i < 200; i++ {
		synctest.Test(t, func(t *testing.T) {
			r := recorder.New()
			defer r.Close() // ends the notifier goroutine, which a bubble does not outlive
			s, _ := r.Subscribe(recorder.StartOfSession())
			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					if _, err := s.Next(context.Background()); err != nil {
						return
					}
				}
			}()
			go func() { _, _ = r.Record(recorder.Event{Kind: recorder.KindRuleArmed}) }()
			s.Close()
			<-done
		})
	}
}

// Kept in real time, outside any bubble: the measurement is the cost of Record on a real clock, which is the contract
// this benchmark exists to state, and the pauses only let real reader goroutines settle between bursts.
//
// The worst case for the recording path is the subscription bound, so that is what is measured. Records are
// paced so each reader has caught up and is waiting again, and only the Record call is timed;
// the readers' reaction is deliberately outside the measurement, because it is theirs.
func BenchmarkRecordLatencyWithWaitingSubscribers(b *testing.B) {
	for _, subs := range []int{0, 1, 16, recorder.DefaultMaxSubscriptions} {
		b.Run(fmt.Sprintf("subs=%d", subs), func(b *testing.B) {
			r := recorder.New()
			for i := 0; i < subs; i++ {
				s, err := r.Subscribe(recorder.Live())
				if err != nil {
					b.Fatal(err)
				}
				go func() {
					for {
						if _, err := s.Next(context.Background()); err != nil {
							return
						}
					}
				}()
			}
			time.Sleep(50 * time.Millisecond) // let every reader block
			// The clock is too coarse to time one Record, so time bursts of 2000 and report the mean
			// per record, taking the median and the worst burst across the run.
			const burst = 2000
			bursts := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				for j := 0; j < burst; j++ {
					_, _ = r.Record(recorder.Event{Kind: recorder.KindRequestObserved})
				}
				bursts = append(bursts, time.Since(start))
				time.Sleep(20 * time.Millisecond) // let the readers drain and wait again
			}
			b.StopTimer()
			sort.Slice(bursts, func(i, j int) bool { return bursts[i] < bursts[j] })
			b.ReportMetric(float64(bursts[len(bursts)/2].Nanoseconds())/burst, "p50-ns/record")
			b.ReportMetric(float64(bursts[len(bursts)*99/100].Nanoseconds())/burst, "p99-ns/record")
			r.Close()
		})
	}
}

// The number of live subscriptions is bounded, so the worst-case cost of recording is a stated
// number rather than an open one. A slot is given back when a subscription ends, however it ends.
func TestSubscriptionsAreBoundedAndSlotsAreReleased(t *testing.T) {
	r := recorder.New(recorder.WithMaxSubscriptions(2))
	a, err := r.Subscribe(recorder.Live())
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrTooManySubscriptions) {
		t.Fatalf("a third subscription = %v, want ErrTooManySubscriptions", err)
	}

	a.Close()
	a.Close() // idempotent: must not release the slot twice
	c, err := r.Subscribe(recorder.Live())
	if err != nil {
		t.Fatalf("a closed subscription's slot was not released: %v", err)
	}
	if _, err := r.Subscribe(recorder.Live()); !errors.Is(err, recorder.ErrTooManySubscriptions) {
		t.Fatalf("Close released its slot twice: %v", err)
	}

	// A subscription that ends by itself (here: drained after close) also gives its slot back.
	r.Close()
	if _, err := b.Next(ctx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("b = %v", err)
	}
	if _, err := c.Next(ctx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("c = %v", err)
	}
	replay, err := r.Subscribe(recorder.StartOfSession())
	if err != nil {
		t.Fatalf("slots of subscriptions that ended were not released: %v", err)
	}
	defer replay.Close()
	if _, err := replay.Next(ctx(t)); !errors.Is(err, io.EOF) {
		t.Fatalf("closed replay: %v", err)
	}
}

// Summarize applies the same bound as Record, and an event built from it carries the full count
// of what was omitted.
func TestSummarizeBoundsThePayloadAndKeepsTheOmissionCount(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(100))
	const total = 5000
	called := 0
	kept, omitted := r.Summarize(total, func(i int) recorder.PartitionRef {
		called++
		return recorder.PartitionRef{Topic: recorder.TopicRef{Name: "orders"}, Partition: int32(i)}
	})

	if len(kept)+omitted != total || omitted == 0 || len(kept) == 0 {
		t.Fatalf("kept %d, omitted %d of %d", len(kept), omitted, total)
	}
	if called > 2*len(kept)+2 {
		t.Fatalf("Summarize inspected %d entries for a summary of %d: it must not walk the whole request", called, len(kept))
	}
	for i, p := range kept {
		if p.Partition != int32(i) {
			t.Fatalf("not a prefix at %d: %+v", i, p)
		}
	}

	ev, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved, Partitions: kept, PartitionsOmitted: omitted})
	if err != nil {
		t.Fatal(err)
	}
	if ev.PartitionsOmitted != omitted || !ev.PartitionsTruncated || !ev.Truncated || len(ev.Partitions) != len(kept) {
		t.Fatalf("the omission was lost or double counted: %+v", ev)
	}
}

func TestSummarizeOfAnEntirelyFittingRequestOmitsNothing(t *testing.T) {
	r := recorder.New()
	kept, omitted := r.Summarize(3, func(i int) recorder.PartitionRef {
		return recorder.PartitionRef{Topic: recorder.TopicRef{Name: "orders"}, Partition: int32(i)}
	})
	if len(kept) != 3 || omitted != 0 {
		t.Fatalf("kept %d omitted %d", len(kept), omitted)
	}
	ev, _ := r.Record(recorder.Event{Kind: recorder.KindRequestObserved, Partitions: kept, PartitionsOmitted: omitted})
	if ev.Truncated || ev.PartitionsTruncated {
		t.Fatalf("a complete summary was marked truncated: %+v", ev)
	}
}

// The producer identity is read from the wire and recorded as it is; only its batches are
// bounded, whole trailing entries at a time, and the cut is counted and marked.
func TestProducerIdentityBatchesAreBoundedWithTheCutCountedAndTheIdentityKept(t *testing.T) {
	r := recorder.New(recorder.WithMaxEventBytes(1024))
	var batches []recorder.BatchRef
	for i := 0; i < 5_000; i++ {
		batches = append(batches, recorder.BatchRef{
			Partition:    recorder.PartitionRef{Topic: recorder.TopicRef{Name: "orders"}, Partition: int32(i)},
			BaseSequence: int32(i),
		})
	}
	txn := "txn-1"
	if _, err := r.Record(recorder.Event{
		Kind:      recorder.KindRequestObserved,
		RequestID: "req-1",
		Producer:  &recorder.ProducerRef{ProducerID: 42, ProducerEpoch: 3, TransactionalID: &txn, Batches: batches},
	}); err != nil {
		t.Fatalf("record: %v", err)
	}

	got := next(t, subscribe(t, r, recorder.StartOfSession()))

	p := got.Producer
	if p == nil || p.ProducerID != 42 || p.ProducerEpoch != 3 || p.TransactionalID == nil || *p.TransactionalID != "txn-1" {
		t.Fatalf("the identity itself must never be cut: %+v", p)
	}
	if !p.BatchesTruncated || !got.Truncated {
		t.Fatalf("the cut is not marked: %+v", got)
	}
	if len(p.Batches) == 0 || len(p.Batches)+p.BatchesOmitted != 5_000 {
		t.Fatalf("kept %d and omitted %d of 5000: the cut must be accounted for", len(p.Batches), p.BatchesOmitted)
	}
	if p.Batches[0].BaseSequence != 0 || p.Batches[len(p.Batches)-1].BaseSequence != int32(len(p.Batches)-1) {
		t.Fatal("what is kept must be a prefix, unaltered")
	}
}

func TestNoProducerIdentityStaysNoneAndIsNeverAZeroIdentity(t *testing.T) {
	r := recorder.New()
	if _, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved, RequestID: "req-1"}); err != nil {
		t.Fatalf("record: %v", err)
	}
	if got := next(t, subscribe(t, r, recorder.StartOfSession())); got.Producer != nil {
		t.Fatalf("an event without an identity must not gain one: %+v", got.Producer)
	}
}

// A transactional id is an identity: it is refused rather than shortened, like the other ids.
func TestATransactionalIDBeyondTheStructuralCapIsRefusedNotShortened(t *testing.T) {
	r := recorder.New()
	txn := strings.Repeat("t", recorder.MaxStructuralBytes+1)
	_, err := r.Record(recorder.Event{
		Kind: recorder.KindRequestObserved, RequestID: "req-1",
		Producer: &recorder.ProducerRef{ProducerID: 1, TransactionalID: &txn},
	})
	if !errors.Is(err, recorder.ErrFieldTooLong) {
		t.Fatalf("err = %v, want ErrFieldTooLong", err)
	}
}

// The byte count is a pointer like every other optional an event holds, so it is copied: a caller
// that keeps its pointer, and a subscriber that changes the event it was given, alter nobody else's.
func TestTheRecordedByteCountIsIsolatedFromCallersAndSubscribers(t *testing.T) {
	r := recorder.New()
	size := 100
	if _, err := r.Record(recorder.Event{Kind: recorder.KindRequestObserved, RequestID: "req-1", Bytes: &size}); err != nil {
		t.Fatalf("record: %v", err)
	}

	size = 999 // the caller still holds its pointer

	first := next(t, subscribe(t, r, recorder.StartOfSession()))
	if first.Bytes == nil || *first.Bytes != 100 {
		t.Fatalf("a change to the caller's value reached the recorder: %v", first.Bytes)
	}
	*first.Bytes = 555 // a subscriber changes the event it received

	second := next(t, subscribe(t, r, recorder.StartOfSession()))
	if second.Bytes == nil || *second.Bytes != 100 {
		t.Fatalf("a subscriber's change reached another subscription: %v", second.Bytes)
	}
}

// Terminal signals are observable without consuming an event or obtaining credit.
func TestTerminalDecisionDoesNotConsumeBacklogOrHideFailure(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(2))
	s := subscribe(t, r, recorder.StartOfSession())
	record(t, r, 1)
	if err, _ := s.TerminalOrChange(); err != nil || s.Position() != 1 {
		t.Fatalf("backlog was consumed or failed: %v", err)
	}
	r.Fail(errors.New("trace defect"))
	r.Close()
	if err, _ := s.TerminalOrChange(); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("failure concealed: %v", err)
	}
	if _, err := s.Next(ctx(t)); !errors.Is(err, recorder.ErrRecorderFailed) {
		t.Fatalf("terminal changed: %v", err)
	}
}

func TestNoCreditStillDetectsEvictionAndDrainedClose(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(1))
	s := subscribe(t, r, recorder.StartOfSession())
	record(t, r, 2)
	if err, _ := s.TerminalOrChange(); !errors.Is(err, recorder.ErrObservationLost) {
		t.Fatalf("loss concealed: %v", err)
	}
	live := subscribe(t, r, recorder.Live())
	r.Close()
	if err, _ := live.TerminalOrChange(); !errors.Is(err, io.EOF) {
		t.Fatalf("drained close not detected: %v", err)
	}
	if _, err := r.SubscribeOpen(recorder.Live()); !errors.Is(err, recorder.ErrClosed) {
		t.Fatalf("late subscription: %v", err)
	}
}
