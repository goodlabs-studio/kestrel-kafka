// Package recorder is the backend-local event recorder specified by ADR-0006. Every event a
// session observes is recorded through it, and every subscriber reads from it.
//
// What it guarantees:
//
//   - Recording is atomic. A sequence number is assigned and the event appended in one step,
//     under one short lock, so sequences start at 1 and have no gaps.
//   - The request path does bounded work. The event is built and size-bounded before the lock;
//     under it there is only the assignment, an append into a fixed ring, and a non-blocking
//     wake of each subscriber. Recording never waits for a subscriber and never leaves the
//     process.
//   - Retention is by count: a ring of DefaultCapacity events, unless configured. Eviction is
//     normal. It becomes a failure only when a subscription still needs an evicted event.
//   - Positions are strict. A subscription whose start was evicted fails at once with a
//     LostError; one that falls behind fails when the next event it needs is gone. It is never
//     handed a later event with the missing ones skipped, and it never completes across a gap.
//   - A loss fails that subscription only.
//
// The recorder knows nothing about Kafka, kfake or any transport.
package recorder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	// DefaultCapacity is the number of events a session retains by default (ADR-0006). It is an
	// initial engineering choice, to be tuned from measurement.
	DefaultCapacity = 16384
	// DefaultMaxEventBytes bounds one event's payload by default.
	DefaultMaxEventBytes = 4096
)

var (
	// ErrClosed is returned by Record after Close. No sequence number is consumed.
	ErrClosed = errors.New("recorder is closed")
	// ErrRecorderFailed marks a recorder that can no longer be trusted; see Fail.
	ErrRecorderFailed = errors.New("recorder failed")
	// ErrObservationLost matches every *LostError under errors.Is.
	ErrObservationLost = errors.New("observation lost")
)

// LostError reports that a subscription needed an event the recorder no longer retains.
type LostError struct {
	Requested uint64 // the sequence the subscription needed
	Oldest    uint64 // the oldest sequence still retained
}

func (e *LostError) Error() string {
	return fmt.Sprintf("observation lost: needed sequence %d but the oldest retained is %d", e.Requested, e.Oldest)
}

// Is makes errors.Is(err, ErrObservationLost) true for a *LostError.
func (e *LostError) Is(target error) bool { return target == ErrObservationLost }

// Option configures a Recorder.
type Option func(*Recorder)

// WithCapacity sets how many events are retained. It must be at least 1.
func WithCapacity(n int) Option { return func(r *Recorder) { r.capacity = n } }

// WithMaxEventBytes sets the payload bound for one event.
func WithMaxEventBytes(n int) Option { return func(r *Recorder) { r.maxEventBytes = n } }

// Recorder holds a session's events. Use New.
type Recorder struct {
	capacity      int
	maxEventBytes int

	mu     sync.Mutex
	ring   []Event // slot for sequence s is (s-1) % capacity
	next   uint64  // the sequence the next event will get; starts at 1
	count  int     // events retained, at most capacity
	closed bool
	failed error
	subs   map[*Subscription]struct{}
}

// New returns an empty recorder. It panics on a non-positive capacity or payload bound, which
// is a programming error rather than a runtime condition.
func New(opts ...Option) *Recorder {
	r := &Recorder{
		capacity:      DefaultCapacity,
		maxEventBytes: DefaultMaxEventBytes,
		next:          1,
		subs:          make(map[*Subscription]struct{}),
	}
	for _, o := range opts {
		o(r)
	}
	if r.capacity < 1 || r.maxEventBytes < 1 {
		panic("recorder: capacity and event size bound must be positive")
	}
	r.ring = make([]Event, r.capacity)
	return r
}

// Record assigns e its sequence number and appends it, and returns the recorded event. Seq and
// Time are set here; any value the caller put in Seq is ignored, and a zero Time becomes now.
//
// The event is bounded and copied before the lock is taken. If the recorder is closed or has
// failed, Record returns an error and consumes no sequence number, so a failure never leaves a
// gap.
func (r *Recorder) Record(e Event) (Event, error) {
	e = bound(e, r.maxEventBytes)
	if e.Time.IsZero() {
		e.Time = time.Now()
	}

	r.mu.Lock()
	if r.failed != nil {
		err := r.failed
		r.mu.Unlock()
		return Event{}, fmt.Errorf("%w: %v", ErrRecorderFailed, err)
	}
	if r.closed {
		r.mu.Unlock()
		return Event{}, ErrClosed
	}
	e.Seq = r.next
	r.ring[(e.Seq-1)%uint64(r.capacity)] = e
	r.next++
	if r.count < r.capacity {
		r.count++
	}
	r.wakeLocked()
	r.mu.Unlock()

	return e.clone(), nil
}

// Latest returns the sequence of the most recently recorded event, or 0 if there is none.
func (r *Recorder) Latest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.next - 1
}

// Oldest returns the sequence of the oldest retained event. With nothing recorded it is 1.
func (r *Recorder) Oldest() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.oldestLocked()
}

func (r *Recorder) oldestLocked() uint64 { return r.next - uint64(r.count) }

// Close ends recording. Subscriptions still drain the events they need if those are retained,
// then end with io.EOF; one whose needed event was evicted ends with a *LostError instead, so a
// normal completion never conceals a gap. Close is idempotent.
func (r *Recorder) Close() {
	r.mu.Lock()
	r.closed = true
	r.wakeLocked()
	r.mu.Unlock()
}

// Fail marks the recorder unreliable, for example after an internal fault. Every subscription,
// and every later Record, then fails with an error wrapping ErrRecorderFailed. This is the one
// condition that fails the whole session rather than one subscription.
func (r *Recorder) Fail(err error) {
	r.mu.Lock()
	if r.failed == nil {
		r.failed = err
	}
	r.wakeLocked()
	r.mu.Unlock()
}

// wakeLocked wakes every subscriber without blocking. Each subscription has a one-slot channel,
// so a wake that finds one already pending is simply dropped, and a wake can never be missed:
// the subscriber re-checks the recorder after taking it.
func (r *Recorder) wakeLocked() {
	for s := range r.subs {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// Position says where a subscription starts. Build one with From, StartOfSession or Live.
type Position struct {
	live bool
	seq  uint64
}

// From delivers event seq, then the ones after it, in order. Sequences start at 1.
func From(seq uint64) Position { return Position{seq: seq} }

// StartOfSession is From(1).
func StartOfSession() Position { return Position{seq: 1} }

// Live delivers the events recorded after the subscription is established.
func Live() Position { return Position{live: true} }

// Subscribe registers a subscription at pos. For Live, the starting sequence is read and the
// subscription registered under the same lock that Record takes, so no event can be recorded
// in between; reading the latest sequence first and subscribing afterwards would lose events.
//
// A From position that has already been evicted fails here, at once, with a *LostError. It
// never silently starts from the oldest retained event.
func (r *Recorder) Subscribe(pos Position) (*Subscription, error) {
	if !pos.live && pos.seq < 1 {
		return nil, errors.New("sequences start at 1")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed != nil {
		return nil, fmt.Errorf("%w: %v", ErrRecorderFailed, r.failed)
	}
	cursor := pos.seq
	if pos.live {
		cursor = r.next
	} else if oldest := r.oldestLocked(); cursor < oldest {
		return nil, &LostError{Requested: cursor, Oldest: oldest}
	}
	s := &Subscription{r: r, cursor: cursor, wake: make(chan struct{}, 1)}
	r.subs[s] = struct{}{}
	return s, nil
}

// Subscription is one subscriber's view of the stream, at its own pace and from its own
// position. A subscription is used from one goroutine at a time.
type Subscription struct {
	r      *Recorder
	wake   chan struct{}
	cursor uint64 // the next sequence to deliver; guarded by r.mu
	err    error  // terminal; guarded by r.mu
}

// Position returns the sequence of the next event the subscription will deliver.
func (s *Subscription) Position() uint64 {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	return s.cursor
}

// Next returns the next event, in sequence order and without gaps, waiting for it if it has
// not been recorded yet. It returns the subscription's terminal error once and forever after:
// io.EOF when the recorder closed and every event was delivered, a *LostError when a needed
// event was evicted, an error wrapping ErrRecorderFailed if the recorder failed, or ctx's
// error if ctx ends first. A context error is not terminal: Next may be called again.
func (s *Subscription) Next(ctx context.Context) (Event, error) {
	for {
		s.r.mu.Lock()
		ev, done, err := s.stepLocked()
		s.r.mu.Unlock()
		if done {
			return ev, err
		}
		select {
		case <-s.wake:
		case <-ctx.Done():
			return Event{}, ctx.Err()
		}
	}
}

// stepLocked tries to deliver one event. done is false only when the subscription is caught up
// and should wait.
func (s *Subscription) stepLocked() (ev Event, done bool, err error) {
	r := s.r
	if s.err != nil {
		return Event{}, true, s.err
	}
	if r.failed != nil {
		return s.finishLocked(fmt.Errorf("%w: %v", ErrRecorderFailed, r.failed))
	}
	if oldest := r.oldestLocked(); s.cursor < oldest {
		return s.finishLocked(&LostError{Requested: s.cursor, Oldest: oldest})
	}
	if s.cursor < r.next {
		ev = r.ring[(s.cursor-1)%uint64(r.capacity)].clone()
		s.cursor++
		return ev, true, nil
	}
	if r.closed {
		return s.finishLocked(io.EOF)
	}
	return Event{}, false, nil
}

func (s *Subscription) finishLocked(err error) (Event, bool, error) {
	s.err = err
	delete(s.r.subs, s)
	return Event{}, true, err
}

// Close unsubscribes. It is idempotent, and Next then returns io.EOF.
func (s *Subscription) Close() {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	if s.err == nil {
		s.err = io.EOF
		delete(s.r.subs, s)
	}
}
