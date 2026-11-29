// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package main

import (
	"io"
	"testing"
	"testing/synctest"
	"time"
)

// The control plane has no authentication or TLS. A session may bind its brokers to any interface
// (cluster.endpoints), but that is the data plane: it never moves the control listener, and the
// control listener refuses anything that is not loopback.
func TestTheControlPlaneAcceptsOnlyLoopbackWhateverASessionBinds(t *testing.T) {
	for addr, ok := range map[string]bool{
		"127.0.0.1:0":    true,
		"127.0.0.1:5000": true,
		"[::1]:5000":     true,
		"localhost:5000": true,
		"0.0.0.0:5000":   false,
		":5000":          false,
		"[::]:5000":      false,
		"10.0.0.7:5000":  false,
		"example.org:80": false,
		"no-port":        false,
	} {
		if err := requireLoopback(addr); (err == nil) != ok {
			t.Errorf("requireLoopback(%q) = %v, want accepted=%v", addr, err, ok)
		}
	}
}

func TestTheOwnerIsGoneOnlyWhenStandardInputEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		t.Cleanup(func() { _ = w.Close() }) // also ends a write that a wrong watch left unread, so a failure is not a bubble deadlock
		gone := watchForEOF(r)

		// Bytes written are not a signal either way; only the end of the stream is. Once every goroutine is blocked (the write has
		// been consumed, the watch is reading), nothing else can still be on its way, so "not gone" is concluded over that, not
		// over a pause.
		go func() { _, _ = w.Write([]byte("ignored")) }()
		synctest.Wait()
		select {
		case <-gone:
			t.Fatal("the owner was reported gone while its pipe was still open")
		default:
		}

		_ = w.Close()
		<-gone
	})
}

func TestAReadErrorOnStandardInputAlsoMeansTheOwnerIsGone(t *testing.T) {
	r, w := io.Pipe()
	gone := watchForEOF(r)
	_ = w.CloseWithError(io.ErrClosedPipe)
	select {
	case <-gone:
	case <-time.After(5 * time.Second):
		t.Fatal("a failed standard input did not end the watch")
	}
}

func TestWithinReportsWorkThatDoesNotFinishInsteadOfWaitingForIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		const bound = 100 * time.Millisecond
		start := time.Now()

		finished := within(bound, func() { <-release })

		if finished {
			t.Fatal("work that never finishes was reported as finished")
		}
		if waited := time.Since(start); waited != bound {
			t.Fatalf("within gave up after %v of virtual time, want exactly its bound %v", waited, bound)
		}
		if !within(time.Second, func() {}) {
			t.Fatal("work that finishes at once was reported as unfinished")
		}
	})
}

// With the flag, the sidecar leaves when its standard input ends, and it does so on its own.
func TestTheSidecarExitsWhenItsOwnerClosesStandardInput(t *testing.T) {
	r, w := io.Pipe()
	exited := make(chan error, 1)
	go func() {
		exited <- runWith([]string{"--listen", "127.0.0.1:0", "--exit-on-stdin-eof", "--shutdown-grace", "2s"}, r)
	}()

	// Real time and a real listener, signal handler and process loop: the run loop records no event for "still waiting", so
	// this absence is bounded by the clock. Its deterministic form (the watch reports gone only at the end of the stream) is
	// TestTheOwnerIsGoneOnlyWhenStandardInputEnds, in a bubble.
	select {
	case err := <-exited:
		t.Fatalf("the sidecar exited before its owner was gone: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	_ = w.Close()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("the sidecar failed to shut down after end of file: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the sidecar kept running after its owner closed standard input")
	}
}

// Without the flag, standard input means nothing: a sidecar started by hand is not stopped by it.
func TestWithoutTheFlagEndOfStandardInputDoesNotStopTheSidecar(t *testing.T) {
	r, w := io.Pipe()
	exited := make(chan error, 1)
	go func() { exited <- runWith([]string{"--listen", "127.0.0.1:0"}, r) }()
	_ = w.Close()

	// Real time, as above: an absence of shutdown in a real process loop that has no event for it.
	select {
	case err := <-exited:
		t.Fatalf("the sidecar stopped on end of standard input without being asked to: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
}
