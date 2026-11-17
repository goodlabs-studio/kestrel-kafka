package main

import (
	"io"
	"testing"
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
	r, w := io.Pipe()
	gone := watchForEOF(r)

	// Bytes written are not a signal either way; only the end of the stream is.
	go func() { _, _ = w.Write([]byte("ignored")) }()
	select {
	case <-gone:
		t.Fatal("the owner was reported gone while its pipe was still open")
	case <-time.After(200 * time.Millisecond):
	}

	_ = w.Close()
	select {
	case <-gone:
	case <-time.After(5 * time.Second):
		t.Fatal("the owner was not reported gone after its pipe closed")
	}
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
	release := make(chan struct{})
	defer close(release)
	start := time.Now()

	finished := within(100*time.Millisecond, func() { <-release })

	if finished {
		t.Fatal("work that never finishes was reported as finished")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("within waited for work that never finishes")
	}
	if !within(time.Second, func() {}) {
		t.Fatal("work that finishes at once was reported as unfinished")
	}
}

// With the flag, the sidecar leaves when its standard input ends, and it does so on its own.
func TestTheSidecarExitsWhenItsOwnerClosesStandardInput(t *testing.T) {
	r, w := io.Pipe()
	exited := make(chan error, 1)
	go func() {
		exited <- runWith([]string{"--listen", "127.0.0.1:0", "--exit-on-stdin-eof", "--shutdown-grace", "2s"}, r)
	}()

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

	select {
	case err := <-exited:
		t.Fatalf("the sidecar stopped on end of standard input without being asked to: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
}
