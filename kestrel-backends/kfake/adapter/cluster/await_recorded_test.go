// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// A response is visible to its client before its ResponseWritten is recorded. AwaitRecorded returns only once every response that
// reached a client has been recorded: the settled response watermark. It is not a completion boundary of a stimulus in general
// (a connection closed or reset, a withheld response, an unacknowledged request are not responses written and are not counted).

func TestAwaitRecordedWaitsForTheResponseInFlightToBeRecordedAndReturnsAtOnceWhenNoneIs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		if n := tr.AwaitRecorded(context.Background(), time.Minute); n != 0 {
			t.Fatalf("with nothing in flight AwaitRecorded = %d, want 0", n)
		}

		first := tr.beginWrite() // a response has reached the socket; its record has not been made
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(context.Background(), time.Minute) }()
		synctest.Wait()
		select {
		case n := <-done:
			t.Fatalf("AwaitRecorded returned %d while a response was still being written and recorded", n)
		default:
		}

		tr.endWrite(first) // the response is recorded
		synctest.Wait()
		select {
		case n := <-done:
			if n != 0 {
				t.Fatalf("AwaitRecorded = %d after the response was recorded, want 0", n)
			}
		default:
			t.Fatal("AwaitRecorded did not return once the response was recorded")
		}
	})
}

func TestAwaitRecordedGivesUpExactlyAtItsLimitAndSaysHowManyAreOutstanding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 2 * time.Second
		tr := newTransport()
		a, b := tr.beginWrite(), tr.beginWrite()
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(context.Background(), limit) }()

		time.Sleep(limit - time.Nanosecond)
		synctest.Wait()
		select {
		case n := <-done:
			t.Fatalf("AwaitRecorded gave up %v early with %d outstanding", time.Nanosecond, n)
		default:
		}

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case n := <-done:
			if n != 2 {
				t.Fatalf("AwaitRecorded reported %d outstanding at its limit, want 2", n)
			}
		default:
			t.Fatalf("AwaitRecorded did not give up at its limit of %v", limit)
		}
		tr.endWrite(a)
		tr.endWrite(b)
	})
}

func TestAnExpiredAwaitRecordedDoesNotMakeShutdownGiveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		id := tr.beginWrite()
		go func() { tr.AwaitRecorded(context.Background(), time.Second) }()
		time.Sleep(time.Second)
		synctest.Wait()

		tr.writeMu.Lock()
		gaveUp := tr.writeGaveUp
		tr.writeMu.Unlock()
		if gaveUp {
			t.Fatal("a query that gave up poisoned the give-up flag Shutdown's drain relies on")
		}
		tr.endWrite(id)
	})
}

// The query, not only Shutdown, drains: a response already written to the client whose recording is suspended is outstanding, the
// query cannot report success while it is, and it returns at once when the recording is made, not when its limit passes.
func TestAwaitRecordedOnARealWriteWhoseRecordingIsSuspendedCannotSucceedUntilItIsRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr, obs := writeBlocked(t, time.Minute) // the socket write is done; the record is held
		const limit = 30 * time.Second
		start := time.Now()
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(context.Background(), limit) }()

		time.Sleep(limit - time.Nanosecond)
		synctest.Wait()
		select {
		case n := <-done:
			t.Fatalf("AwaitRecorded returned %d although a response the client has was not recorded", n)
		default:
		}

		obs.unblock()
		synctest.Wait()
		select {
		case n := <-done:
			if n != 0 {
				t.Fatalf("AwaitRecorded = %d once the response was recorded, want 0", n)
			}
		default:
			t.Fatal("AwaitRecorded did not return once the response was recorded")
		}
		if elapsed := time.Since(start); elapsed != limit-time.Nanosecond {
			t.Fatalf("AwaitRecorded took %v; it returns when the recording is made, not at its limit", elapsed)
		}
		if got := obs.written(); len(got) != 1 {
			t.Fatalf("the response is recorded when the query returns: %v", got)
		}
	})
}

// With the recording suspended and nobody releasing it, the query reports the response as outstanding at its limit instead of
// answering success.
func TestAwaitRecordedOnARealWriteStillSuspendedAtItsLimitReportsItOutstanding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr, obs := writeBlocked(t, time.Minute)
		if n := tr.AwaitRecorded(context.Background(), time.Second); n != 1 {
			t.Fatalf("AwaitRecorded = %d at its limit with one unrecorded response, want 1", n)
		}
		obs.unblock()
		synctest.Wait()
	})
}

// The barrier covers the writes outstanding when it is called. A response begun afterwards, by unrelated traffic that never stops,
// is not waited for: once the earlier writes are recorded the barrier returns although later ones are still being recorded.
func TestAwaitRecordedIsNotPostponedByWritesBegunAfterItsBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		earlier := tr.beginWrite()
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(context.Background(), time.Hour) }()
		synctest.Wait()

		later := tr.beginWrite() // unrelated traffic arrives after the boundary and is still in flight
		tr.endWrite(earlier)
		synctest.Wait()
		select {
		case n := <-done:
			if n != 0 {
				t.Fatalf("AwaitRecorded = %d, want 0: the write it covers was recorded", n)
			}
		default:
			t.Fatal("a write begun after the boundary postponed the barrier")
		}
		tr.endWrite(later)
	})
}

// The wait ends when its caller gives up, reporting what was still outstanding; it does not run on to its own limit.
func TestAwaitRecordedEndsWhenItsContextIsCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		id := tr.beginWrite()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(ctx, time.Hour) }()
		synctest.Wait()
		select {
		case n := <-done:
			t.Fatalf("returned %d before the caller gave up", n)
		default:
		}

		cancel()
		synctest.Wait()
		select {
		case n := <-done:
			if n != 1 {
				t.Fatalf("AwaitRecorded = %d after cancellation, want the 1 still outstanding", n)
			}
		default:
			t.Fatal("AwaitRecorded kept waiting after its context was cancelled")
		}
		tr.endWrite(id)
	})
}
