// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/hold"
)

// Retention of a response across the peer's close (ADR-0015 amendment, "retention across a peer close", #56).
//
// By default a response hold is resolved by the loss of its connection (ADR-0015 section 3a): nothing is written. A rule that asks
// for retention changes only what the peer's close means to that hold. The transport records the close when it observes it (a
// ConnectionClosed, whose position in the trace is the position of the observation) and keeps its own end of the socket open while
// the response is retained, so that a release is a write attempt on a socket the transport has not closed: a half-closed peer can
// still read it, a reset cannot. The attempt and what the socket said are the delivery recorded with the resolution; they claim a
// hand-off to the socket and never receipt, and never a delivery on a terminated connection:
//
//   - WRITTEN: no peer close had been observed when the write began and every byte was accepted;
//   - WRITE_FAILED: no peer close had been observed when the write began and the socket write failed;
//   - PEER_CLOSED: a peer close (FIN or RST, or another read failure) had been observed before the write began. A reset is never
//     written to; after a FIN the write is attempted and recorded as an attempt, and no ResponseWritten is recorded.

// RetainedResponse is the session's side of a response retained across the peer's close. It runs when the response is about to be
// written, in the connection's writer. closedAlready says the peer's close had been observed before the hold could begin: nothing can
// be retained then, and the hold begins as lost. It blocks until the hold is decided and returns whether the response is to be written
// and, if it is, finish, which the transport calls once the write attempt has ended with what became of it. A nil finish with release
// true means the response was not retained and is written as the genuine response, recorded as such.
type RetainedResponse func(conn string, size int, closedAlready bool) (release bool, finish func(hold.Delivery))

// HoldResponseRetained retains the response of requestID across the peer's close until hold returns. Like HoldResponse, nothing is
// retained, and hold never runs, for a request with no response or no binding.
func (t *Transport) HoldResponseRetained(requestID string, retain RetainedResponse) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.byRequest[requestID]; f != nil && !f.noResponse && f.conn.observed {
		f.holdRetained = retain
	}
}

// retainedWriteLimit bounds the one write of a released retained response, so that a peer that stopped reading cannot hold a release
// for ever: a write that does not complete is a failed attempt, recorded as such.
const retainedWriteLimit = 10 * time.Second

// retainResponse runs the retained hold of f for a response of size bytes. It returns false when nothing is to be written. Otherwise
// it may return a function that ends the attempt, which the caller defers after the response and its record were written.
func (c *tconn) retainResponse(f *frame, size int) (bool, func()) {
	c.mu.Lock()
	closedAlready := c.closed || c.peerClose != ""
	if !closedAlready {
		c.retained++
	}
	c.mu.Unlock()
	release, finish := f.holdRetained(c.id, size, closedAlready)
	if closedAlready {
		return false, nil
	}
	if !release {
		c.endRetained()
		return false, nil
	}
	if finish == nil {
		c.endRetained()
		return true, nil
	}
	c.mu.Lock()
	peer := c.peerClose
	c.writingRetained = true
	probe := &writeProbe{}
	if peer != hold.PeerRST {
		c.probe = probe
	}
	c.mu.Unlock()
	if peer == hold.PeerRST {
		// A reset connection is never written to.
		finish(hold.Delivery{Outcome: hold.DeliveryPeerClosed, PeerClose: peer, Attempt: hold.AttemptNone})
		c.endRetained()
		return false, nil
	}
	f.noDelivery = peer != ""
	_ = c.Conn.SetWriteDeadline(time.Now().Add(retainedWriteLimit))
	attempt := &retainedAttempt{end: func() {
		_ = c.Conn.SetWriteDeadline(time.Time{})
		c.mu.Lock()
		c.probe = nil
		c.mu.Unlock()
		finish(probe.delivery(peer))
	}}
	f.attempt = attempt
	return true, func() {
		// A write that did not complete, or never started, ends here; one that did ended before its response was recorded.
		attempt.run()
		c.endRetained()
	}
}

// retainedAttempt is the end of the write attempt of one retained response: its delivery is recorded once, either right after the
// socket accepted the response (before the ResponseWritten it describes is recorded, so a release is always recorded before the
// response it released) or when the attempt ended without one.
type retainedAttempt struct {
	once sync.Once
	end  func()
}

// run ends the attempt; a nil attempt (a response that is not retained) and a second call do nothing.
func (a *retainedAttempt) run() {
	if a != nil {
		a.once.Do(a.end)
	}
}

// endRetained ends one retention: the close of the connection that was recorded and the socket close that were deferred while it
// lasted happen now, in that order, after the delivery was recorded.
func (c *tconn) endRetained() {
	c.mu.Lock()
	c.retained--
	c.writingRetained = false
	var emit func()
	if c.writing == 0 {
		// A write of an ordinary response of the connection is still being recorded: its end records the close.
		emit = c.deferredEmit
		c.deferredEmit = nil
	}
	closeRaw := c.retained == 0 && c.rawClosePending
	if closeRaw {
		c.rawClosePending = false
	}
	c.mu.Unlock()
	if emit != nil {
		emit()
	}
	if closeRaw {
		_ = c.Conn.Close()
	}
}

// writeProbe records the socket writes of one retained response.
type writeProbe struct {
	calls int
	want  int
	n     int
	err   error
}

func (c *tconn) recordWrite(want, n int, err error) {
	c.mu.Lock()
	pr := c.probe
	if pr != nil {
		pr.calls++
		pr.want += want
		pr.n += n
		if err != nil && pr.err == nil {
			pr.err = err
		}
	}
	c.mu.Unlock()
}

// delivery is what became of the write, given the peer close observed when it began (empty for none).
func (pr *writeProbe) delivery(peer string) hold.Delivery {
	attempt, class := hold.AttemptNone, ""
	switch {
	case pr.calls == 0:
	case pr.err == nil && pr.n == pr.want:
		attempt = hold.AttemptAccepted
	default:
		attempt = hold.AttemptFailed
		if pr.err != nil {
			class = errorClass(pr.err)
		} else {
			class = "short-write"
		}
	}
	switch {
	case peer != "":
		return hold.Delivery{Outcome: hold.DeliveryPeerClosed, PeerClose: peer, Attempt: attempt, ErrorClass: class}
	case attempt == hold.AttemptAccepted:
		return hold.Delivery{Outcome: hold.DeliveryWritten, Attempt: attempt}
	case attempt == hold.AttemptNone:
		return hold.Delivery{Outcome: hold.DeliveryWriteFailed, Attempt: attempt, ErrorClass: "no-write"}
	}
	return hold.Delivery{Outcome: hold.DeliveryWriteFailed, Attempt: attempt, ErrorClass: class}
}

// classifyPeerClose says how a failed read saw the peer's end close. A read the transport itself ended (its own close under the
// reader) and a timeout are not a peer close.
func classifyPeerClose(err error) string {
	var ne net.Error
	switch {
	case err == nil, errors.Is(err, net.ErrClosed), errors.As(err, &ne) && ne.Timeout():
		return ""
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return hold.PeerFIN
	case isReset(err):
		return hold.PeerRST
	}
	return hold.PeerReadError
}

func isReset(err error) bool {
	if errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "connection reset") || strings.Contains(text, "forcibly closed")
}

// errorClass names what kind of error a failed socket write was: a coarse class, never the text of the error.
func errorClass(err error) string {
	var ne net.Error
	text := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, net.ErrClosed):
		return "closed"
	case isReset(err):
		return "reset"
	case errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	case errors.Is(err, io.ErrShortWrite):
		return "short-write"
	case errors.Is(err, syscall.EPIPE), strings.Contains(text, "broken pipe"), strings.Contains(text, "aborted"):
		return "broken-pipe"
	}
	return "other"
}
