package cluster

import (
	"net"
	"testing"
	"time"
)

// The bound of a stall is counted from the moment the stall first holds something back (stall.go), not from the
// moment the broker first looked for input: a broker that waits for a request on a stalled connection has had
// nothing held back yet.
func TestInputStallBoundStartsWhenInputIsPending(t *testing.T) {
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
	select {
	case r := <-done:
		t.Fatalf("a read with no input returned before any input arrived: %+v", r)
	default:
	}

	sent := time.Now()
	if _, err := client.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || r.n != 1 {
		t.Fatalf("read = %d, %v; want the held byte", r.n, r.err)
	}
	if held := r.at.Sub(sent); held < bound-50*time.Millisecond {
		t.Fatalf("the byte was handed on after %v; the bound of %v counts from the moment it arrived", held, bound)
	}
}
