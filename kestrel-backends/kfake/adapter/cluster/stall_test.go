// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// The bound of a stall is counted from the moment the stall first holds something back (stall.go), not from the
// moment the broker first looked for input: a broker that waits for a request on a stalled connection has had
// nothing held back yet.
//
// It runs in a synctest bubble: the transport wrapper and its timers are the real ones, the connection is an in-memory
// pipe, and time is virtual and exact, so the boundary is asserted to the nanosecond instead of with a tolerance and no
// sleep guesses another goroutine's progress.
func TestInputStallBoundStartsWhenInputIsPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 300 * time.Millisecond
		client, server := net.Pipe()
		defer client.Close()
		tc := &tconn{Conn: server, t: &Transport{}, lost: make(chan struct{})}
		tc.stall.Store(newConnStall(StallSpec{
			InputAfter: 0, OutputAfter: -1, Bound: bound,
		}))
		defer tc.stall.Load().stop()

		type result struct {
			n   int
			err error
			at  time.Time
		}
		done := make(chan result, 1)
		go func() {
			buf := make([]byte, 16)
			n, err := tc.Read(buf)
			done <- result{n, err, time.Now()}
		}()

		// Nothing is pending for longer than the bound: the stall holds nothing back, so it must not release.
		time.Sleep(bound + 150*time.Millisecond)
		synctest.Wait()
		select {
		case r := <-done:
			t.Fatalf("a read with no input returned before any input arrived: %+v", r)
		default:
		}

		sent := time.Now()
		if _, err := client.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}

		// One nanosecond before the bound, with everything that can run having run: still held.
		time.Sleep(bound - time.Nanosecond)
		synctest.Wait()
		select {
		case r := <-done:
			t.Fatalf("the byte was handed on at %v, before the bound of %v counted from its arrival", r.at.Sub(sent), bound)
		default:
		}

		// At the bound: released, once.
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case r := <-done:
			if r.err != nil || r.n != 1 {
				t.Fatalf("read = %d, %v; want the held byte", r.n, r.err)
			}
			if held := r.at.Sub(sent); held != bound {
				t.Fatalf("the byte was handed on after %v; the bound of %v counts from the moment it arrived", held, bound)
			}
		default:
			t.Fatalf("the byte was not handed on at the bound of %v", bound)
		}
	})
}
