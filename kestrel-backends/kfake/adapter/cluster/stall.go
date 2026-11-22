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
}

// connStall is the state of one stalled connection.
type connStall struct {
	spec      StallSpec
	released  chan struct{}
	relOnce   sync.Once
	timerOnce sync.Once
	timer     atomic.Pointer[time.Timer]
	read      atomic.Int64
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

// readLimit is how many bytes a read of up to want may take now, blocking while the stall holds input back. ok is
// false when the connection was lost while it waited.
func (s *connStall) readLimit(want int, lost <-chan struct{}) (limit int, ok bool) {
	if s == nil || s.spec.InputAfter < 0 || s.isReleased() {
		return want, true
	}
	allowed := s.spec.InputAfter - s.read.Load()
	if allowed <= 0 {
		s.engage()
		select {
		case <-s.released:
			return want, true
		case <-lost:
			return 0, false
		}
	}
	if int64(want) > allowed {
		return int(allowed), true
	}
	return want, true
}

// writeThrough writes p to the socket, stopping at the output boundary of a stall until it is released.
func (c *tconn) writeThrough(p []byte) (int, error) {
	s := c.stall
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
