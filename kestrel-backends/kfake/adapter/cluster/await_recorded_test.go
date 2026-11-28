package cluster

import (
	"testing"
	"testing/synctest"
	"time"
)

// A response is visible to its client before its ResponseWritten is recorded. AwaitRecorded is what makes the recorder's latest
// sequence a completion boundary of a stimulus that has returned: it returns only once every response in flight is recorded.

func TestAwaitRecordedWaitsForTheResponseInFlightToBeRecordedAndReturnsAtOnceWhenNoneIs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		if n := tr.AwaitRecorded(time.Minute); n != 0 {
			t.Fatalf("with nothing in flight AwaitRecorded = %d, want 0", n)
		}

		tr.beginWrite() // a response has reached the socket; its record has not been made
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(time.Minute) }()
		synctest.Wait()
		select {
		case n := <-done:
			t.Fatalf("AwaitRecorded returned %d while a response was still being written and recorded", n)
		default:
		}

		tr.endWrite() // the response is recorded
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
		tr.beginWrite()
		tr.beginWrite()
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(limit) }()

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
		tr.endWrite()
		tr.endWrite()
	})
}

func TestAnExpiredAwaitRecordedDoesNotMakeShutdownGiveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newTransport()
		tr.beginWrite()
		go func() { tr.AwaitRecorded(time.Second) }()
		time.Sleep(time.Second)
		synctest.Wait()

		tr.writeMu.Lock()
		gaveUp := tr.writeGaveUp
		tr.writeMu.Unlock()
		if gaveUp {
			t.Fatal("a query that gave up poisoned the give-up flag Shutdown's drain relies on")
		}
		tr.endWrite()
	})
}
