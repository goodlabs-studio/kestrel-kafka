// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// A stall (ADR-0015 amendment, D2-04, D2-06, D2-07, D2-08) is a connection rule that does not close the connection
// but stops bytes in one or both directions at a declared byte boundary, counted from accept. It is released by its
// bound passing, or the connection (session) closing; each is one decision, taken once. What a stall is NOT: a close
// (the connection stays open, its client is never told anything) and an event (nothing but the connection's own
// events, delayed, is recorded: the proof is the trace that follows the release and the client's own socket).

// StallSpec says where a stalled connection stops. A negative boundary means that direction is not stalled.
type StallSpec struct {
	InputAfter  int64         // bytes the broker reads before it stops reading (0: it reads nothing)
	OutputAfter int64         // bytes the broker writes before it stops writing (0: it writes nothing)
	Bound       time.Duration // the release bound, counted from the moment the stall first holds something back

	// Pacing shapes the broker's output without holding any of it back: Chunk bytes at a time with Gap between pieces, or no
	// faster than BytesPerSecond. Both zero is no pacing. The bound is counted from the first shaped write.
	Chunk          int
	Gap            time.Duration
	BytesPerSecond int64
}

func (s StallSpec) paced() bool { return s.Chunk > 0 || s.BytesPerSecond > 0 }

// connStall is the state of one stalled connection.
type connStall struct {
	spec      StallSpec
	released  chan struct{}
	relOnce   sync.Once
	timerOnce sync.Once
	timer     atomic.Pointer[time.Timer]
	read      atomic.Int64
	held      []byte // the input byte that arrived at the boundary, kept until the stall is released
	written   atomic.Int64
}

func newConnStall(spec StallSpec) *connStall {
	return &connStall{spec: spec, released: make(chan struct{})}
}

// engage starts the bound the first time the stall holds something back.
func (s *connStall) engage() {
	s.timerOnce.Do(func() { s.timer.Store(time.AfterFunc(s.spec.Bound, s.release)) })
}

// release resolves the stall, once: whatever races it (the bound, the close) finds it resolved.
func (s *connStall) release() { s.relOnce.Do(func() { close(s.released) }) }

func (s *connStall) isReleased() bool {
	select {
	case <-s.released:
		return true
	default:
		return false
	}
}

// stop ends the bound's timer when the connection is gone.
func (s *connStall) stop() {
	if t := s.timer.Load(); t != nil {
		t.Stop()
	}
}

// readLimit is how many bytes a read of up to want may take now. atBoundary is true when the input boundary is
// reached and the stall still holds: the caller must then wait for input to be pending before it engages the bound
// (holdInput), because the bound is counted from the moment the stall first holds something back, not from the
// moment the broker first looked for input.
func (s *connStall) readLimit(want int) (limit int, atBoundary bool) {
	if s == nil || s.spec.InputAfter < 0 || s.isReleased() {
		return want, false
	}
	allowed := s.spec.InputAfter - s.read.Load()
	if allowed <= 0 {
		return 0, true
	}
	if int64(want) > allowed {
		return int(allowed), false
	}
	return want, false
}

// writeThrough writes p to the socket, stopping at the output boundary of a stall until it is released.
func (c *tconn) writeThrough(p []byte) (int, error) {
	n, err := c.writeStalled(p)
	c.recordWrite(len(p), n, err)
	return n, err
}

func (c *tconn) writeStalled(p []byte) (int, error) {
	s := c.stall.Load()
	if s != nil && s.spec.paced() && !s.isReleased() {
		return c.writePaced(p)
	}
	if s == nil || s.spec.OutputAfter < 0 || s.isReleased() {
		n, err := c.Conn.Write(p)
		if s != nil {
			s.written.Add(int64(n))
		}
		return n, err
	}
	total := 0
	allowed := s.spec.OutputAfter - s.written.Load()
	if allowed >= int64(len(p)) {
		n, err := c.Conn.Write(p)
		s.written.Add(int64(n))
		return n, err
	}
	if allowed > 0 {
		n, err := c.Conn.Write(p[:allowed])
		s.written.Add(int64(n))
		total += n
		if err != nil {
			return total, err
		}
		p = p[allowed:]
	}
	s.engage()
	select {
	case <-s.released:
	case <-c.lost:
		return total, net.ErrClosed
	}
	n, err := c.Conn.Write(p)
	s.written.Add(int64(n))
	return total + n, err
}

// writePaced writes p whole and in order, but in pieces with a pause between them (fragments) or at a rate (throttle), until the
// pacing is released by its bound or the connection is lost; what is left is then written at once. Nothing is held back for ever,
// so a paced write always ends.
func (c *tconn) writePaced(p []byte) (int, error) {
	s := c.stall.Load()
	s.engage()
	chunk, gap := s.spec.Chunk, s.spec.Gap
	if s.spec.BytesPerSecond > 0 {
		chunk = int(s.spec.BytesPerSecond / 20) // twenty pieces a second
		if chunk < 1 {
			chunk = 1
		}
		gap = time.Duration(float64(chunk) / float64(s.spec.BytesPerSecond) * float64(time.Second))
	}
	total := 0
	for len(p) > 0 {
		n := len(p)
		if n > chunk && !s.isReleased() {
			n = chunk
		}
		w, err := c.Conn.Write(p[:n])
		total += w
		s.written.Add(int64(w))
		if err != nil {
			return total, err
		}
		p = p[n:]
		if len(p) == 0 {
			break
		}
		timer := time.NewTimer(gap)
		select {
		case <-timer.C:
		case <-s.released:
			timer.Stop()
		case <-c.lost:
			timer.Stop()
			return total, net.ErrClosed
		}
	}
	return total, nil
}

// holdInput is a read at the input boundary. It waits until a byte of input is actually pending (it takes one byte
// off the socket to know), engages the bound at that moment, and holds the byte until the stall is released or the
// connection lost; it then hands the byte on first. A stall with nothing to hold back never starts its bound.
func (c *tconn) holdInput(p []byte) (int, error) {
	s := c.stall.Load()
	if len(s.held) == 0 {
		var one [1]byte
		n, err := c.Conn.Read(one[:])
		if n > 0 {
			s.held = append(s.held, one[0])
			s.engage()
		}
		if err != nil {
			c.noteReadError(err)
			if len(s.held) == 0 {
				return 0, err
			}
		}
	}
	select {
	case <-s.released:
	case <-c.lost:
		return 0, net.ErrClosed
	}
	n := copy(p, s.held)
	s.held = s.held[n:]
	s.read.Add(int64(n))
	c.collect(p[:n])
	return n, nil
}
