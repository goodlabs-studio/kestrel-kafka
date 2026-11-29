// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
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

// The query, not only Shutdown, drains: a response already written to the client whose recording is suspended is outstanding, the
// query cannot report success while it is, and it returns at once when the recording is made, not when its limit passes.
func TestAwaitRecordedOnARealWriteWhoseRecordingIsSuspendedCannotSucceedUntilItIsRecorded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr, obs := writeBlocked(t, time.Minute) // the socket write is done; the record is held
		const limit = 30 * time.Second
		start := time.Now()
		done := make(chan int, 1)
		go func() { done <- tr.AwaitRecorded(limit) }()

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
		if n := tr.AwaitRecorded(time.Second); n != 1 {
			t.Fatalf("AwaitRecorded = %d at its limit with one unrecorded response, want 1", n)
		}
		obs.unblock()
		synctest.Wait()
	})
}
