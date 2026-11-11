package recorder_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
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
func TestALiveSubscriptionStartsWithoutLosingOrRepeatingAtTheBoundary(t *testing.T) {
	r := recorder.New(recorder.WithCapacity(1 << 16))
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
		RequestID:  strings.Repeat("x", 10_000),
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
	if len(got.RequestID) >= 10_000 {
		t.Fatal("a huge field was not shortened")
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
	r := recorder.New()
	s := subscribe(t, r, recorder.StartOfSession())

	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := s.Next(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("next with nothing to read = %v", err)
	}
	record(t, r, 1)
	if got := next(t, s).Seq; got != 1 {
		t.Fatalf("after a context timeout the subscription must still work: %d", got)
	}
}

func TestEventIDsAreDerivedFromSequence(t *testing.T) {
	r := recorder.New()
	ev, _ := r.Record(recorder.Event{})
	if ev.ID() != "evt-1" {
		t.Fatalf("id = %q", ev.ID())
	}
}
